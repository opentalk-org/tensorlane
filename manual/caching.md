# Caching

This chapter explains how Fieldgraph avoids recomputing: what an op key is made of, how cell and call keys name single results, how a store lays out rows and results on disk, how a run decides what to skip, how `keep` and `refresh` change that decision, how branches, refs, pins and tags record runs, and how garbage collection reclaims space. Each section first says what happens in plain words, then gives the precise rules. Where the design in `docs/` and the code disagree, this chapter describes the code and says so.

## The idea

An op is a function. Its output for one row depends only on the op's code and the values it reads, so Fieldgraph names every result by exactly those two things and stores it under that name. A later run that asks for the same code on the same values finds the name and reuses the result instead of calling the op. Table names, column names, file paths, batching and placement are not part of the name, so they can change freely.

```text
 code of normalize() ──► op key 2c59…ae ─┐
                                         ├─► cell key  = H(op key, constants, input value keys)
 cleaned.text = "  Hello THERE  " ──► value key ─┘            │
                                                              ▼
                                   edges/<edge hash>/<group>.lance  holds "hello there"
```

Rows live in immutable row groups (`groups/`). A derived column is an *edge*: a file of outputs per group, filed under an edge hash computed from the op key and the edge hashes of its inputs (`edges/`). Two tables that apply the same op to the same source share the edge.

### Current status

Reuse works within one coordinator process and does not survive a restart of the host:

- Within one process (a Python session, a long-running `fg server`), rerunning unchanged code skips the op entirely: the job writes no `fg.calls` rows. After a rename or `keep`, rows are served from cache (`fg.calls.status = 'cached'`, `rows_cached > 0`).
- Each local `fg run` opens the store in a new host process. That process rebuilds its view of the store from the catalog's `sources` rows only: it knows the row groups, but not which columns were computed (recipes) or which edge files hold them (cell runs). Both reuse checks depend on that knowledge, so every rerun from the CLI calls the op again for every row, with the same `call_key`s and `rows_cached = 0`. `fg plan` still reports the step as `cached`, because it compares op keys and recipes statically and never looks at the stored edges.

The rest of this chapter describes the reuse rules as the code implements them for the in-process case. Store layout, keys, refs, pins and GC behave the same in both cases.

Code: crates/fg-coordinator/src/frag_cache.rs, crates/fg-coordinator/src/options.rs, crates/fg-coordinator/src/control.rs, crates/fg-embed/src/lane.rs

## Op keys

An op key is 16 bytes (32 hex digits) that identify an op's behaviour. It is computed on the client when a `.tlane` file is checked, from the Python source the op reaches. `fg.ops` lists every op key the store has seen; `fg plan` compares them.

What enters the op key:

| Input | Detail |
| --- | --- |
| The op's own source | Function or class, as a token stream. |
| Reached code | Same-file functions, classes and module-level globals (`SCALE = 2`) the source mentions by name, and project modules it imports, transitively. |
| Shape | Function or class, async or not, generator or not. |
| Third-party package versions | For every top-level import of every reached file that does not resolve to a project file: the module name and its version from the nearest `uv.lock` (searched up to 9 parent directories). |
| PEP 723 script metadata | If any reached file has a `# /// script` block, its lines are hashed instead of `uv.lock`. |

Normalization removes comments, blank lines, trailing whitespace, indentation width, line breaks inside brackets and backslash continuations. Everything else counts, including docstrings, parameter names and local variable names.

What does not enter the op key: the file path (moving a file keeps the key), unreached helpers, the Python version (unless set in PEP 723), `retries`, `timeout`, `concurrency`, `batch`, `profile`, worker count and placement, the store location, and the `.tlane` binding names.

| Change | Op key |
| --- | --- |
| Add a comment or blank line, reindent | unchanged |
| Move `clean.py` to another directory | unchanged |
| `tune normalize(batch = …)`, worker counts | unchanged |
| Edit a docstring, rename a local or parameter | changes |
| Rename the function | changes (use `keep`) |
| Edit a reached helper or global | changes |
| Upgrade an imported package in `uv.lock` | changes |

Package versions are looked up by import name, so a module whose import name differs from its distribution name (`sklearn`, `PIL`, `yaml`) is keyed without a version. Class ops: literal `__init__` arguments do not enter the op key today, so changing one does not invalidate cached outputs (the design says they should).

The hash is BLAKE3 over a domain tag and length-framed parts, truncated to 16 bytes. For ops defined through `.tlane`, `fg.ops.code_hash` equals `op_key`. The parsed-file cache is in process memory, keyed by path, mtime, size and inode; nothing is written to disk.

Code: crates/fg-lane/src/pyast_deps.rs, crates/fg-lane/src/pyast.rs, crates/fg-logic/src/value_edge.rs, crates/fg-model/src/ids.rs

## Cell and call keys

Beyond the op key, a few more keys name results and decide reuse. All are 16-byte BLAKE3 derivations with a domain tag.

| Key | Derived from | Names |
| --- | --- | --- |
| value key | `"value"`, the value's logical type tag, its bytes (`"null"` for nulls); a blob by its hash and name | one input value |
| constants | each literal argument as Arrow IPC, combined with the argument names; secrets by name, never by value; committed N→1 values by their value key | a call site's constant arguments |
| cell key | op key, constants, the value keys of the call's column and value arguments in parameter-name order | one 1→1 result |
| call key | the cell key of a batch call, or for stream and chain calls the op key, constants and the stream inputs | one `fg.calls` row |
| recipe key | op key, constants, and the bound column/value **names** | "this column is computed by this code from these columns" |
| edge hash | op key, constants, and per argument its name and the input's edge hash, or `root#<ordinal>` for a root column | one derived column's output files |
| group hash | the encoded Lance bytes of a row group | one row group |
| supergroup hash | up to 256 consecutive group hashes (a final partial chunk: `"tail"` and its first group) | a `done_bits` row |

Consequences:

- Identical input values give identical cell keys in any table, so the per-row cache is global per op key.
- Edge hashes contain no table or column names, so renaming a table or column keeps them. They do contain the op's parameter names and the declaration order of root columns.
- Recipe keys do contain column names: after a rename the column is no longer "covered" and the run falls back to per-row lookups (see [Renames](#renames)).

Code: crates/fg-logic/src/keys.rs, crates/fg-lane/src/lower_hash.rs, crates/fg-lane/src/deploy.rs, crates/fg-node/src/stamp.rs

## Store layout

A store is a directory (local) or a bucket prefix (S3-compatible). Everything except the catalog is immutable and named by hash.

```text
<store>/
├── _fieldgraph.json                  {"layout":5,"project":"calls"}; one project per store
├── _coordinator.lock                 `fg server`'s single-coordinator lease (30 s TTL, renewed every 10 s)
├── _catalog/
│   ├── catalog.sqlite                the catalog (local stores; S3 stores keep it in the local cache dir)
│   ├── host.lock                     which local process hosts the store
│   └── snapshot.sqlite.zst           catalog snapshot (written by `fg server` only)
├── _commits/<seq:012>.cbor           commit log: one record per catalog commit
├── groups/<group>.lance              row groups (Lance v2.2), with an _id key map in the file tail
├── edges/<edge>/<group or run>.lance derived-column outputs, with a cell-key map in the file tail
├── blobs/<id & 0xff:02x>/<id:016x>.pack   blob packs: data, JSON index, u32 tail length
├── deletions/<hash>.roaring          spilled deletion bitmaps
└── runs/<job>.parquet                run snapshots larger than 4 KiB
```

- **Groups.** Each publish round seals new fragments into row groups named by the hash of their bytes. Root tables, `from` copies, 1→N children, SQL outputs and `fg.calls`/`fg.errors`/`fg.logs` are all groups.
- **Edges.** Outputs of a 1→1 column for one fragment. A file named after the group holds a complete, folded column for that group; other names are content hashes of partial runs. The tail key map maps cell keys to rows, which is what per-row lookups probe.
- **Blobs.** Binary values up to 64 KiB stay inline in their cell; larger ones go to a pack. Blobs up to 4 MiB share a pack until it reaches 64 MiB; a larger blob gets a single-entry pack of its own. A cell holds a 16-byte address: pack id (32 bits), offset (48), length (48).
- **Deletions.** Deleting rows never rewrites a group: the catalog records a deletion bitmap per group, inline up to 4 KiB, spilled to `deletions/` beyond that.
- **`_commits`.** Each catalog commit is first written as `_commits/<seq>.cbor` with a create-if-absent PUT, so two coordinators cannot both commit sequence N. Records carry source appends, row deletions, run snapshots, `fn_keep` entries and ref changes. A fresh host restores `snapshot.sqlite.zst` (if `catalog.sqlite` is missing) and replays newer commits. Only `fg server` writes snapshots and truncates older commits.

The design in `docs/value-edge-model.md` also lists `epacks/`, `masks/`, `stats/`, `index/<canon_fn>/`, `index/_id/` and standalone `blobs/<hash>.blob`. Code for them exists but nothing calls it at runtime; current stores do not contain them. Its group size targets (64–128 MiB, 4K–2M rows) are not applied either: groups are as large as a publish round.

### Catalog tables

`catalog.sqlite` holds the store's own tables and the coordinator's tables in one file. The ones that matter for caching:

| Table | Holds |
| --- | --- |
| `sources` | One row per row group of each table: `source_id` (the full table name), `seq`, `group_hash`, deletion sequence and bitmap, row count. |
| `supergroup_done` | 32-byte `done_bits` per (supergroup, edge hash, mask, deletion seq), plus the canonical op key. |
| `runs` | Run snapshots: for each table the job touched, its groups and edge files; `pinned`. |
| `refs`, `tags` | Branches, failed runs and tags; tag → job. |
| `fn_keep` | `keep` links: new op key → old op key. |
| `cache_pins` | Pinned edges and groups (`edge:<hash>`, `group:<hash>`). |
| `edge_hits` | Per edge: last time marked done, and a counter. |
| `tombstones` | Containers marked for deletion, with the time. |
| `group_stats` | Min/max per group and numeric column, for SQL pruning. |
| `chains`, `links` | Stream and chain checkpoints. |
| `values` | Committed N→1 results (inline or blob). |
| `ops`, `jobs` | Op versions and job records (the `fg.ops` and `fg.jobs` system tables). |

`fn_index_mode`, `supergroup_epacks`, `key_map_runs`, `pack_redirect`, `external_pins` and `store_lock` exist but nothing writes them at runtime. See [sql.md](sql.md#system-tables) for what SQL exposes.

Code: crates/fg-store/src/schema.sql, crates/fg-model/src/sql/sqlite.sql, crates/fg-store/src/commit.rs, crates/fg-store/src/lease.rs, crates/fg-node/src/storage.rs, crates/fg-model/src/formats.rs

## How a run decides what to compute

A run walks its targets stage by stage. For each 1→1 column it asks three questions, cheapest first:

```text
  stage: cleaned.norm (op normalize)
  ┌─────────────────────────────────────────────────────────────────────────────┐
  │ 1. Is the whole stage done?                                                 │
  │    recipe in this session matches  AND  every supergroup's done_bits are 1  │──yes──► skip, no lease, no calls
  │    for (edge hash, all-rows mask, no deletions)                             │
  └──────────────┬──────────────────────────────────────────────────────────────┘
                 no
  ┌──────────────▼──────────────────────────────────────────────────────────────┐
  │ 2. Which fragments are covered?                                             │
  │    a fragment whose done bit is set and whose edge file this session knows  │──► skipped, its edge reused
  │    is marked covered for the node                                           │
  └──────────────┬──────────────────────────────────────────────────────────────┘
                 the rest
  ┌──────────────▼──────────────────────────────────────────────────────────────┐
  │ 3. Per row: probe the cell key in the known edge files' key maps            │──hit─► reuse (rows_cached)
  └──────────────┬──────────────────────────────────────────────────────────────┘
                 miss
                 ▼
             call the op (rows_in), write a new edge file
```

**`done_bits`.** Groups are numbered in order and chunked into supergroups of 256. For each (supergroup, edge hash) the catalog keeps a 256-bit mask. A bit is set when a commit covers that group completely with no failed rows. Checking a whole table is one catalog query per edge. The masks are recorded only for the all-rows mask and deletion sequence 0: a table with any deleted rows never takes the fast path. Failed rows are never cached, so a group with a failure keeps its bit clear and is retried next time.

**Folding.** Each commit of a column folds that fragment's partial edge files into one dense file named after the group. The design's "up to 8 partial runs before folding" is not implemented; folding happens on every commit.

**What `fg plan` shows.** `fg plan file.trun::target` prints each node as `cached`, `stale(op)` (op key differs from the stored one with that op name), `stale(recipe)` (same op, different inputs or constants) or `new`. It compares the lowered graph with `fg.ops`, successful `fg.calls` and the previous job's recorded `.tlane`; it does not read `done_bits` or input data. `fg plan --branch B` compares with the head of branch `B`. `fg explain` shows why a target will recompute.

**Cache modes.** `tune op(cache = "value" | "group")` and `storage(cache = "value" | "group")` parse but nothing reads them, and automatic per-op index selection is not wired: every op gets per-row lookups through edge key maps. `storage(cache = false)` does work: the column is not stored and is dropped as a target.

Code: crates/fg-coordinator/src/placement.rs, crates/fg-coordinator/src/jobs.rs, crates/fg-coordinator/src/catalog_ops.rs, crates/fg-node/src/reuse.rs, crates/fg-logic/src/decide.rs, crates/fg-lane/src/plan.rs

## Tiers

The assignment sigil of a `let` decides whether a result is stored and cached. See [language.md](language.md) for syntax.

| Sigil | Tier | Stored as a table | Cached |
| --- | --- | --- | --- |
| `=` | ephemeral | no; no full table name | no |
| `~=` | cached | no | yes, per cell |
| `$=` | stored | yes | yes |
| `$~=` | stored, disk-cached | yes | yes, plus a local copy on worker NVMe |

Code: crates/fg-lane/src/ast.rs

## 1→N reuse

A 1→N op (one parent row yields many children) is reused per parent:

- A fragment whose parents were all expanded under an accepted recipe and the same input version is skipped.
- Otherwise each parent's first stored child carries a stamp derived from the parent's call key. If it matches, the parent's children are kept; if not, the parent runs again and its old children are voided.
- A parent with no children is recorded as covered, so it is not called again.
- A parent whose call failed or stopped part-way is not a hit: its children are voided and nothing is recorded as covered.

With `keep=[op]`, children of completed parents under the old op key are kept and only new parents run. The design's `child_end_offsets` index is not used.

Code: crates/fg-node/src/reuse.rs, crates/fg-node/src/expand.rs, crates/fg-coordinator/src/round.rs

## Streams, chains and resume

N→1, N→M, `by=`, `count=`, loops and actors run as *chains*: a sequence of links, each consuming new input and producing a checkpoint. The catalog's `chains` table has one row per call key (op, status `open`, `returned` or `failed`); `links` has one row per step with its key, previous state, input digest, the input version read up to and the checkpoint's location.

A link's key is `H(op key, previous state, input digest)`; link 0 starts from the call key. When a run starts, the coordinator loads the chains for the op keys (and kept keys), compares the inputs read so far with the current input versions, and resumes:

- Input only appended: continue from the last link's checkpoint.
- Input changed at link j: restart from link j−1's checkpoint; later links whose recomputed key matches are reused (early cutoff).
- A returned chain whose input is live restarts from link 0; any change to a loop chain resets all loop chains.

A failed or cancelled run keeps its links, and `refs/failed/<job>` keeps its run snapshot alive, so a rerun resumes from the last checkpoint. The rank count of a rank-split chain is part of its call key; worker counts and batching are not.

Code: crates/fg-coordinator/src/resume.rs, crates/fg-coordinator/src/chains.rs, crates/fg-logic/src/chain.rs, crates/fg-node/src/chain.rs

## keep and refresh

**In plain words.** `keep` says "I changed this op's code, but its old outputs are still right: keep them and only compute rows that have none". `refresh` says "recompute these outputs even though nothing changed". A refresh can name a whole op, or a view selecting the `_id`s of the rows to redo.

| Where | keep | refresh |
| --- | --- | --- |
| `.trun` | `run r(t, keep = [op])` | `refresh = [op]`, or `refresh = { op = view }` |
| CLI | `fg run f.trun::r --keep op` | `fg run f.trun::r --refresh op` (list form only) |
| Python | `run_lane(..., keep=["op"])` | `run_lane(..., refresh=["op"])` (list form only) |

Names are op names, not tables or columns. The `{ op = view }` form becomes the slice `SELECT _id FROM <view>`; to refresh rows matching a predicate, declare a view with that `WHERE` and name it. Arbitrary SQL in the slice itself is not accepted.

```text
let bad_numbers = sql`SELECT _id FROM ${numbers} WHERE x = 3`
run fix_bad(numbers.half, keep = [half], refresh = { half = bad_numbers })
```

Checks before the run:

| Error | Cause |
| --- | --- |
| `op X is both kept and refreshed; keep= and refresh= exclude each other` | the op is in `keep` and in a list `refresh` |
| `keep names op X, which this run does not run` | |
| `op X has no earlier code that wrote the same output to keep` | nothing stored under another op key |
| `refresh names op X, which this run does not run` | |
| `refresh of op X maps to something that is not a view selecting _id values` | the slice target is not a view of `_id`s |

What each does:

- **`keep` alone.** Before the run, the coordinator records `fn_keep(new key → old key)`; `fg.ops.keeps` shows it. Coverage and per-row lookups then accept outputs stored under the old key (and its own kept ancestors), so only rows without an output run. The edge hash computed from the `.tlane` is not canonicalized through `fn_keep` (the design says it should be), so the new op key still gets its own edge hash.
- **`refresh = [op]`.** Coverage and the per-row cache are ignored for that op; every row runs. Old outputs stay on disk until GC.
- **`keep` with a slice (`refresh = { op = view }`).** The column gets an *overlay edge*: `H("overlay", base edge, normalized predicate, new op key)`, and columns of the same table that read it get `H("overlay", their edge, "downstream", overlay)`. Rows the view selects run under the new code; all others are served from the kept outputs. The base edge is never written to, so a later run without the slice still sees the old outputs.

Current gaps:

- Overlay edges are applied only inside the run. A later scoped query lowers the `.tlane` without the slice, looks for the plain edge hash of the new op key, finds no files and leaves the column out (`No field named half`); the old `.tlane` still shows the old values, including the old failures. `examples/basics/failures.py` fails at this step.
- The done bits of a sliced run are recorded under the plain edge hash, not the overlay edge.
- Downstream overlay propagation covers same-table readers only.

Code: crates/fg-lane/src/deploy.rs, crates/fg-coordinator/src/options.rs, crates/fg-logic/src/shape.rs, crates/fg-logic/src/value_edge.rs, crates/fg-node/src/stages.rs

## Branches and refs

**In plain words.** Every run leaves a pointer in the store. A successful run moves a branch to itself, like a git commit; a failed run gets its own pointer so its checkpoints are not collected; a tag names a run forever. These pointers decide what garbage collection keeps.

| Ref | Kind | Written when |
| --- | --- | --- |
| `refs/heads/<branch>` | `branch` | a job ends `succeeded`. `<branch>` is `--branch`/`branch=`, default `main`. |
| `refs/failed/<job>` | `failed` | a job ends `failed`, `partial` or `cancelled`. |
| `refs/tags/<tag>` | `tag` | `fg job tag JOB TAG`, `Job.tag(TAG)`, or a run with `tag=` that succeeds. |

Every job that ends moves a ref, including maintenance jobs: the coordinator's background `compact <table>` jobs (which merge small fragments of `fg.calls`, `fg.logs` and other tables) run without a branch, so when one succeeds it moves `refs/heads/main` to itself. After `fg run … --branch exp/strip`, `main` can point at the compaction job that followed.

Branch names may not be empty, contain `..`, whitespace or control characters, or start or end with `/`. The name is checked when the job finishes, so a bad name fails the ref update, not the submit.

Each job records `parent_job` in `fg.jobs.options`: the job its branch pointed at when it was submitted (falling back to `main` for a new branch). That is the commit history.

```bash
fg run pipeline.trun::prep --branch exp/strip -m "strip punctuation"
fg branch                      # name and head job of each branch
fg branch -d exp/strip         # delete a branch ref; refuses main
fg log                         # all jobs, newest first: id, status, description
fg log --branch exp/strip      # walk parent_job back from the branch head
fg plan pipeline.trun::prep --branch exp/strip
```

`fg branch -d` deletes only `refs/heads/*`; nothing deletes `refs/failed/*` or `refs/tags/*`. `fg branch`, `fg pin` and `fg unpin` always open the local store and ignore `--cluster`. In SQL every ref is a schema: `"main".cleaned` (see [sql.md](sql.md#ref-qualified-schemas)).

Code: crates/fg-coordinator/src/fence.rs, crates/fg-coordinator/src/stage.rs, crates/fg/src/lane_run.rs, crates/fg-store/src/lease.rs

## Pins and tags

Four mechanisms keep things from being collected. They are separate flags:

| Command | Sets | Protects |
| --- | --- | --- |
| `fg pin RUN` / `fg unpin RUN` | `runs.pinned` | the run's snapshot and the groups and edges it lists, from store GC. Fails with not-found for a job that wrote no table. |
| `Job.pin()` / `Job.unpin()`, `p.cache.pin(JOB, kind="job")` | `fg.jobs.pinned` | the job row from `p.gc(JOB)`; edges attributed to the job in `p.cache` accounting. Not checked by store GC. `unpin` also clears `runs.pinned`. |
| `fg job tag JOB TAG`, `Job.tag(TAG)`, `run(..., tag=)` | `jobs.pinned`, `tags`, `refs/tags/TAG` | the run snapshot (store GC, via ref and tag) and `p.cache` accounting. |
| `p.cache.pin("edge:<hash>")`, `p.cache.pin("group:<hash>", kind="group")` | `cache_pins` | that edge's files or that group, from store GC and `p.cache.drop`. A key without the `edge:`/`group:` prefix is accepted but protects nothing. |

Code: crates/fg-store/src/fleet.rs, crates/fg-store/src/cache_gc.rs, crates/fg-coordinator/src/fence.rs, crates/fg-coordinator/src/cache_admin.rs

## Garbage collection

Nothing is collected automatically: no background GC runs, in local or server mode. Three tools reclaim space.

### Store GC: `fg store gc`

```text
fg store gc [--older-than 7d] [--dry-run] [--budget N|DURATION] [--max-bytes SIZE] [--json]
```

Sweeps the local store's containers (`groups/`, `edges/`, `blobs/`, `runs/`, `deletions/`, and the unused `epacks/`, `masks/`, `stats/`, `index/`) in two phases:

```text
   pass 1                                pass 2 (a later run)
   not live and older than --older-than  tombstoned, and no lease started
   ──► tombstoned (recorded in catalog)  before the tombstone ──► deleted
```

A container is live when any of these reaches it:

- a row group in `sources` (every current group of every table) and its spilled deletion bitmap;
- a run snapshot that is pinned, named by any ref, or tagged, and every group and edge file that snapshot lists (if the store has no refs at all, every run snapshot);
- a blob pack owned by a table or a chain, or with no owner; checkpoint packs of chain links;
- a `cache_pins` entry.

Only refs' own runs are live, not their ancestors: an older run on a branch becomes collectable once the branch moves on. `refs/failed/*` refs are never removed, so their runs stay live.

| Option | Meaning |
| --- | --- |
| `--older-than` | Retention before tombstoning: `ms`, `s`, `m`, `h`, `d` units; default `7d`. `0s` tombstones everything unreferenced now. |
| `--dry-run` | Count what would be tombstoned and deleted; change nothing. |
| `--budget` | Cap deletions in this pass: an integer container count, or a duration. Tombstoning is not capped. |
| `--max-bytes` | Cap bytes deleted in this pass (`1GB`, `512MB`, `1048576`; powers of 1024). |
| `target` | Accepted and ignored. |

Output: `[dry-run] tombstoned N containers, deleted M containers`, or `{"dry_run", "tombstoned", "deleted"}` with `--json`. Store GC does not clear `supergroup_done` for edges it deletes.

### Coordinator GC: `p.gc(target)` and `fg store gc --cluster`

`Project.gc(target=None)` (and `fg store gc` against a cluster) asks the coordinator to collect:

| `target` | Effect |
| --- | --- |
| none | Store sweep with retention `FG_RETENTION` (seconds or `<n>s|m|h|d`; default 7 days). |
| a job id | Forget the job's row (refused if the job is pinned), then sweep the tables it wrote with zero retention. |
| `cache:<op>` | Clear `supergroup_done` for that op and retire its cell runs; its next run computes again. |
| anything else | Sweep with zero retention. |

This path does not wait for leases. `fg store gc --cache` is unrelated: it removes unused node-local environments, bundles and temporary directories.

### Priced cache GC: `p.cache`

`Project.cache` prices every edge and group by what it costs to keep against what it would cost to recompute, and drops the ones not worth keeping.

```python
s = p.cache.summary()  # totals and per-item scores
p.cache.simulate(mode="budget", max_gb=50)  # what gc() would drop
p.cache.simulate(mode="overdue")
p.cache.gc(mode="budget", max_usd_mo=5.0)  # simulate, then drop each evicted item
p.cache.drop("edge:c3b3e1906479b5c0a72f5995b40d213d")  # dry run by default
p.cache.drop("edge:c3b3e1906479b5c0a72f5995b40d213d", dry_run=False, force=False)
p.cache.pin("edge:c3b3e1906479b5c0a72f5995b40d213d", label="keep for paper")
```

Pricing (`pricing=` on each call merges over the defaults):

| Field | Default |
| --- | --- |
| `storage_usd_per_gb_month` | 0.015 |
| `cpu_usd_per_hr` | 0.20 |
| `gpu_usd_per_hr` | 1.20 |
| `gpu_tiers` | `4090`, `L4`, `A10G`: 0.8; `A100`, `L40S`: 1.8; `H100`, `H200`: 3.0 |
| `op_cost_usd_per_1k_rows` | `{}` (per op name, for paid APIs) |

Scores per item, from `fg.calls` rows that computed (cache hits excluded):

```text
storage_usd_mo = bytes / 1e9 × storage_usd_per_gb_month
recompute_usd  = cpu_s/3600 × cpu rate + gpu_s/3600 × gpu rate + rows/1000 × op rate
breakeven_days = min(30 × recompute_usd / storage_usd_mo, 365000)
keep_ratio     = breakeven_days / max(idle_days, 1) × (1 + ln(1 + hits))
overdue        = idle_days ≥ 1 and keep_ratio < 1
```

`idle_days` counts from the edge's last `edge_hits` time, which is when it was last marked done, not when it was last read. Worker seconds count as CPU time only for calls without GPU time. GPU tiers are never applied today because the GPU model is not recorded.

Each item has a `status`: `pinned` (cache pin or a pinned job among its runs), `active` (any lease active or one of its runs running), `tagged`, `overdue` or `keep`. The first three are protected. Branch refs do not protect an item here, unlike in store GC. An item's `runs` are attributed partly by matching the op name in jobs' `.tlane` text, so they can include unrelated jobs.

`simulate` walks unprotected items in order of increasing `keep_ratio` (then larger first). In `budget` mode it evicts edges while the remaining total exceeds `max_gb` (decimal GB) or `max_usd_mo`, or while an item has been idle at least `retention_days`; in `overdue` mode it evicts every overdue item. Groups are evicted only when overdue. The report has `freed_bytes`, `freed_usd_mo`, `evicted_count`, `kept_bytes`, `kept_usd_mo`, `evicted_items`, `cold_runs` (runs that lose an output) and `warm_runs`. `gc` runs the simulation and drops each evicted item without a dry run.

`drop(target, dry_run=True, force=False)` takes `edge:<hash>`, `group:<hash>`, `op:<name>` or a bare op name. It deletes the edge's or group's files and clears its `done_bits`; it is refused for an edge with a pin or while leases are active, unless `force=True`. `force` on a group deletes it even if a table still uses it. It never touches `blobs/`, jobs, ops, calls or tags. Op-name targets look for `edges/<op key>`, which does not match how edges are named, so they find nothing (`bytes_freed: 0`); drop by edge hash, which `summary()` lists.

Code: crates/fg/src/lane_run.rs, crates/fg-store/src/fleet.rs, crates/fg-store/src/commit.rs, crates/fg-logic/src/value_edge.rs, crates/fg-coordinator/src/gc.rs, crates/fg-coordinator/src/admin.rs, crates/fg-store/src/cache_gc.rs, crates/fg-coordinator/src/cache_admin.rs, crates/fg-coordinator/src/cache_summary.rs, python/fieldgraph/cache.py

## Renames

| Rename | What happens |
| --- | --- |
| A column in `.tlane` (`norm $=` → `normalized $=`) | Same edge hash. The recipe key changes, so the column is not "covered"; per-row lookups find every value: the run makes one `cached` call and computes nothing. |
| A derived table (`let cleaned` → `let tidy`) | Same edge hashes; a new table name (`calls.pipeline.tidy`) and source. In-process runs serve every row from cache, as above. |
| A root table bound with `from_store("x")` | The stored name is the `.tvar` pointer name, so renaming the `.tlane` binding changes nothing stored. |
| The order of root columns in a type | Changes edge hashes (roots are identified by ordinal); everything downstream recomputes. |
| An op function | Changes the op key: use `keep = [op]` to reuse its outputs. |
| An op's `.py` file location | Nothing: the path is not in the op key. |

The design's promise of zero recomputation holds in-process (no op calls), but a rename still writes a `cached` call record, and across a host restart everything recomputes anyway (see [Current status](#current-status)).

Code: crates/fg-lane/src/lower_hash.rs, crates/fg-lane/src/names.rs, crates/fg-logic/src/keys.rs
