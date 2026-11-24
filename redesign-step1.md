# Redesign step 1: op keys and coverage (rules 2 and 9)
This is a design, checked by reading the code at d1bbd967; nothing was built or run. It implements rules
2 and 9 of `redesign.md` and fixes step 0's two B items (`redesign-step0.md`, B). After it, coverage is
the only way a run finds its work. It was revised after an independent review, which raised two blockers
(parameter order, 2.1; deletes, 2.1 and 2.3).

## 0. The mechanism in short
- **Keys.** An op key names the packages of the env its worker runs: a uv env's lock, or a docker
  image's digest. Default arguments are labelled by qualname, never by module path.
- **Old keys** keep working with no data rewrite. The first run under the new rules records a per-call
  `kept_calls` row (new base → old base) wherever data exists only under the old base. `kept_keys`
  already does this for `keep=`, per op.
- **Coverage.** Each finished fragment records, per consumer, a base and a digest over its arguments'
  data files, in parameter order, plus its deletion file where rows are kept. It comes in a `covered`
  message fenced by the lease generation.
- **Runs** read only uncovered fragments. Compaction runs only on the coordinator and carries coverage.
  Leases are scrambled classes of fragment ids, and a job splits only when there is enough to split.
- **Deleted:** `current_cells`, the read-everything fallback, row-hash partition filters, `_check_env`.

## 1. Keys (rule 2)
### 1.1 What enters the op key
The op key stays `blake3(code_hash | sorted packages | shape_bits)` (ops.py:226). Three changes:

**1. Labels lose the module path.** Five labels carry `obj.__module__`, so a moved package changes the
key: defaults `{qual}.default{i}` (keys.py:358), kwdefaults `{qual}.{k}` (keys.py:360), function-level
`from m import n` (keys.py:377), the lambda fallback `code {qual}` (keys.py:322) and dataclass values
`dc:{module}.{qualname}` (keys.py:586). Each becomes the qualname alone, as code pieces already are
(keys.py:326). `reaches` keeps full names, since it is not part of `code_hash` (keys.py:624–633).

**2. Versions come from the worker's env.** The walker records package names only. The versions come
from the env of the op's worker:
- `env=None`: the client's `uv.lock` (`find_lock`, keys.py:128), as today.
- `env="dir"`: `<project>/dir/uv.lock` via `lock_versions` (keys.py:97).
- `env="docker://…@sha256:<d>"`: each package the op reaches gets the version `image:<d>`. `p.worker`
  already requires the digest form (project.py:413–419), so the digest is plain text, known at planning
  with no pull and no registry call. An op that reaches no package gets no image in its key: system
  libraries stay out of keys (design §4).

Three cases are planning errors that name the op: a package the env lock lacks, an import the client
cannot resolve (skipped silently today, keys.py:367–370), and an op served by two workers with different
envs.

Callables passed as values (keys.py:588–590) are keyed with the op's env.

`key=` and `stream=` stay in `shape_bits` byte for byte (ops.py:215–225). In a uv env, a package bump
re-keys only the ops that import that package. A new image digest re-keys the ops of that image that
reach any package.

### 1.2 Where keying happens
Today `_op_key` is fixed in `fg.op` (ops.py:226) and `key_base` in `__call__` (ops.py:379). The worker env
is only known later, at `p.worker` (project.py:398) and `_run_request` (project.py:530), and step 0's test
assigns the worker after the call (`tests/test_redesign_repro.py:62–67`).

New: `Op` keeps `code_hash` and package names; `_run_request` computes `op_key`, `key_rest` and
`key_base` per call node in topological order, since a Value argument carries its producer's base
(ops.py:408) and `init=` Values enter through `init_hash` (ops.py:214, refs.py:156); `anonymous_name`
(spec.py:30) comes after. `_check_env` (project.py:889–912) is deleted.

### 1.3 Which keys change
**Unchanged:** ops with `env=None`, or a uv env, whose reached code has none of the 1.1 labels.
`_check_env` refused any version that differed from the worker's lock (project.py:904–908), so the stored
keys already use the worker's versions.

**Changed:** ops reaching a default, a kwdefault, a function-level project import, a sourceless lambda or
a dataclass constant (most tts-benchmark ops have defaults), and every op of a `docker://` worker.

Through them, `key_rest` changes too: dataclass constants are hashed into it (ops.py:358–361), and so are
producer bases, as `value:{base}` (ops.py:408). With the base change the cell keys, recipes
(coordinator.rs:150), 1→N parent keys, `cache:<op>` keys and `_t_*` names (spec.py:30) all change.

### 1.4 Migration: automatic per-call keep, no rewrite
`kept_keys` already reruns a kept op under the old op key, recomputing each call's base as
`Key::call_base(old op key, key_rest)` (coordinator.rs:301–333). That alone is not enough here, for two
reasons:
- it uses the *new* `key_rest`, which differs whenever a dataclass constant or a moved producer's base is
  in it;
- a consumer whose op key is unchanged, but which reads a moved Value, needs the old base too.

So the unit is the call, not the op:
1. **Legacy keys, for one release.** keys.py gets a `legacy=True` walker mode, with the old labels and
   the client lock. `_run_request` builds every key both ways, so the cascade is exact, and sends
   `legacy_key_base` beside each call base that differs.
2. **The coordinator decides per call.** For a call with a `legacy_key_base`, it looks for data under the
   old base (`recipes.version`, or `calls.base` in `calls_by_base`, schema.rs) and none under the new one.
   If so, and that data predates the store's first new-client run, it inserts `kept_calls(project, base,
   legacy_base)` and runs the call under the old base. One `keys_v2_since` row in `counters` (schema.rs)
   marks that first run, and "predates" compares `recipes.defined` and `calls.started` against it. So a
   worker lock or image bump during the migration release still recomputes. It
   does this in the loop over call nodes where `kept_keys` already rewrites `key_base`
   (coordinator.rs:316–333). Later runs look the new base up in `kept_calls` first, with no legacy key
   needed. Once the code changes, the new base differs, no row matches, and the call recomputes, which is
   `keep=`'s rule.
3. **Values.** `p.get` and a worker's `value` request look up by the client's base (project.py:716,
   process.py:56). Both reach `Catalog::latest_call` (db.rs:1575, through host.rs:1367 and
   worker_link.rs:417–425), which maps a base through `kept_calls` first.
4. **`_t_*` tables.** Their names come from the client's new base (spec.py:30). On the first keep, the
   coordinator registers the new name in the catalog as an alias of the old dataset (no clone: a clone
   would not protect the source's files). gc keeps alias targets.
5. **Explicit `keep=`** on such an op also uses `legacy_key_base` where the client sends one.

**What this gives.** Nothing is rewritten and no planning fails; data only gains catalog rows,
so nothing can be lost. The legacy walker goes the release after; `kept_calls` rows stay valid without it,
because they are keyed by the new base.

**Test.** On a scratch copy of the tts-benchmark store first: the new client computes 0 cells; then the
real store. No rewrite is needed, so none is designed. Release note: "run every script once during this release; calls not
run then recompute once after the legacy walker is removed".

## 2. Coverage (rule 9)
### 2.1 What is recorded
A **consumer** reads a table's rows and keeps per-row results: a computed column, a 1→N op, a stored
row-local view, or an arm of a table with several sources (view.rs `SourceArm`). A new catalog table holds
one row per (table, consumer, fragment):

`coverage(project, tbl, consumer, fragment, base, digest, version)`
- **`base`:** the effective base. It hashes:
  - `key_base` with the job's code version mixed in exactly as the stage mixes it (`job.code(op)`,
    pool.rs:866, table.rs:294–303);
  - `init=` Value blobs and Value arguments (table.rs:305–321);
  - stream identities (compute.rs:24–29);
  - the bases of identity-kept `store=False` inputs (table.rs:390–410);
  - the pinned recipe (compute.rs:32);
  - a per-op tombstone counter (2.4).

  The coordinator computes it at planning with the same function.
- **`digest`:** BLAKE3 (16 bytes) over a list in parameter order (blocker 1). `key_rest` holds parameter
  names and field paths, never column names (ops.py:365–368). So `f(t.x, t.y)` and `f(t.y, t.x)` differ
  only in which column feeds which parameter, and the digest must show that.
  - Each entry is (parameter index, field id, data-file path) for every field of the argument's
    subtree. A struct argument, or a field of one, resolves its whole subtree the way Lance does: the
    file's `schema().field_ids()` plus `fields` (lance-table manifest_build.rs:1285–1296, 1314–1319).
  - Dict and list templates use their slot parameters `p#i` (ops.py:332–335). Identity-kept inputs nest
    their own entries under the parameter that reads them.
  - `ArgValue::Rows` takes the user fields of the schema at check time, as `row_struct` does
    (util.rs:72–84).
  - The consumer's own fields (`c`, `__fg_key_c`, `__fg_recipe_c`) come last.
  - For consumers that keep rows (stored views, source arms, 1→N children), the fragment's
    deletion-file id is in the digest too (blocker 2). For cell columns it is not: a deleted row needs
    no cell.
- **What uncovers a fragment.**
  - An edit moves rows to new fragments (`RewriteRows`, write.rs:573).
  - A retype rewrites an argument's file.
  - Another op's cell write does not count, because `prepare_columns` writes only its own fields
    (write.rs:698–818).
  - A fragment with Lance overlays (`overlays`, lance-table fragment.rs:535) is never covered.
  - Fragment ids are never reused, and after an `Overwrite` the paths differ.
- **When a row is written.** Only after the stage read the whole fragment, every live row got its cell,
  no row failed, and the job had no `limit=`. `limit=` reads everything, as today (table.rs:691).
- **Size.** 1B rows at 65,536 rows per fragment (handle.rs:60) give about 15k rows per consumer, about
  1 MB. The coordinator keeps them in memory (rule 11).

### 2.2 How it is written and fenced
- **The message.** At the end of a stage, or a lease, after its sinks have committed, the node sends one
  `covered` message: the job, the lease generation, and the rows with their digests. The paths come
  from the manifest of the version its own commit returned (`Built::Applied`, host.rs:500; commit.rs:367
  on the direct path).
- **The coordinator** checks the generation with `check_generation` (leases.rs:706), then inserts the rows.
  A row replaces another only if its `version` is newer. Coverage does not travel in `CommitRecord` or in
  commit-log entries, so the log build (host.rs:351–540) gains no code.
- **A chain in one table.** op2 reads c1, and both run in this job. Here c1's path comes from that same
  manifest: the sink commits c1's cells for a fragment before the message, so op2's row names c1's new
  file.
- **On failure.** A refused message or a crash loses coverage, which costs a reread and never a wrong hit.

### 2.3 How a run uses it
`fg_store::coverage::uncovered(ds, consumers)` returns the fragments whose row is missing, or whose base
or digest differs from what `ds`'s manifest gives. It has two callers:
- the coordinator at planning, for every base the catalog can compute (leases in 2.5, rule 7 in step 3);
- the table stage after `resolve_init_values`, for bases that depend on a Value or a stream produced in
  the job.

**What the stage reads.**
- Only the union of the fragments that are uncovered for its columns or needed by a reader in the job
  (2.6), through `scan_addressed_columns` (table.rs:585).
- Inside a fragment it reads, an already-covered column counts its rows as hits without hashing.
- Uncovered rows go through today's probe: `merge_probe` (probe.rs:7), then the op cache
  (compute.rs:33–90). Cell keys stay the truth.

**Deletes (blocker 2).** Today `drop_gone` (view.rs:1523–1556) deletes every row of an arm that the arm
did not send, so the rows of a skipped fragment would be deleted. The rule:
- `drop_gone` always runs, limited to the fragments the arm reread. It deletes `{arm}:{id}` for every
  input id it read whose row was not produced (view.rs:1443–1476). This covers a WHERE column change,
  which rereads a fragment without any delete.
- Deleted rows cannot be read. An arm whose input lost a fragment, or got a new deletion file in one,
  reads all its fragments and runs today's full `drop_gone`.
- A fragment removed by compaction counts as lost only when the carry left its successor uncovered. So
  compaction alone never forces a full reread.

The 1→N orphan sweep (expand.rs:224–260) follows the same rule.

**A fully covered job** ends at planning, with no lease and no node. The coordinator writes its cached
progress and its `fg.calls` rows to the catalog only, and tags the versions it read. A new `read` counter
in `fg.edges` counts the rows each stage read.

### 2.4 Compaction, gc, keep, refresh
**Compaction is coordinator-only.**
- Nodes stop compacting. The `tables.appended` calls at commit.rs:360 and system/writer.rs:155 are
  deleted.
- The coordinator still calls it after it builds commits (host.rs:478–480), and `fg gc` runs Purge
  (gc.rs:358).
- Neither touches a table that a running split job leases or tails.

**The carry.** It runs in `Tables::compact` after `commit_compaction` (write.rs:472–480), through an
`on_rewrite` hook that only the coordinator and `fg gc` set.
- Each `RewriteResult` names its `original_fragments` and `new_fragments` (order.rs:283–356,
  write.rs:452–466).
- New fragments are covered when every original was covered under one base at the read version. They get
  rows with the new paths, and the old rows go in the same transaction.
- The carry is eager because gc removes the `Rewrite` versions (write.rs:44–55).
- When a task or a chain merge (write.rs:464) mixes covered and uncovered fragments, its output is
  uncovered and gets reread once. For small appends that is about one fragment. Compaction is never
  blocked, so `MAX_CHAINS` still holds.
- gc drops the coverage of the columns it drops (gc.rs:299–311).

**`keep=`** moves nothing: a kept call runs under its old base (coordinator.rs:301–333), and its files do
not change.

**`refresh=[op]`** reads everything (table.rs:701).

**`refresh={op: slice}`** (step 5) bumps the op's tombstone counter. Every table holding the op's keys
then misses once: one re-hash per table. Rule 1 needs this, because a row outside the slice can hold the
same key.

### 2.5 Leases
**When a job splits.** It splits only if its uncovered fragments number at least twice its nodes.
Otherwise it runs whole on the home node, which calls workers on other nodes over the data connection.
The tts-benchmark, one fragment, is this case.

**What a lease holds.** A split lease keeps `PartitionRange {count, lo, hi}` and its fencing. The class
of a fragment is now `fib(id) % count`, where `fib(id) = (id × 0x9E3779B97F4A7C15) >> 48`, in place of
the row hash (`in_partitions`, table.rs:1442–1460).
- Scrambling spreads sequential ids, so every lease has rows all along the table, and the home node's
  `_pos` merge keeps flowing. A plain `id % 1024` would give a 16-fragment table to one lease.
- Hand-off, the chunk queue and the tail (table.rs:984–1050) only swap the hash. A tail tests a new
  fragment's class instead of each row's.
- A lease scans only its uncovered fragments.

**Fragments created in a job** (1→N children, appends) are written only by their creator and are never
leased.

**Unchanged:** `by=` buckets hash cell keys (`BY_BUCKETS`, graph.rs:528); `fg.calls.partition` stays, now
the fragment class (compute.rs:244). `partition_hash`/`partition_of` (partition.rs:9–18) become `fib`,
and their row callers go (table.rs:1364–1371, expand.rs:118–120, :448).

### 2.6 Readers in the same job and input kinds
**Readers in the same job.**
- A per-row reader (a 1→N op, a row-local view, a source arm) needs its own uncovered fragments.
- A reader with one call key (a stream parameter, an N→1 or streaming call, a set-based view) needs every
  fragment when its key misses, and none when it hits (`calls_by_key`).

The stage reads the union and sends each reader only the batches of its own fragments. Batches never
cross fragments.

**Input kinds.**
- **Row-local views.** A stored one is a table, with its own fragments. A `store=False` one is recorded on
  its root's fragments; its normalized SQL and `params` enter the consumer's base.
- **Joins** wait for step 2's classification, and read every fragment until then.
- **External tables** (another project's shared table, another store root) are keyed by
  (dataset uri, fragment id). Non-Lance data is an op argument.

## 3. What is deleted

| Code | Where | Lines |
|---|---|---|
| `signature`, `fresh_fragments`, `record_current`, the sig/fresh branch of `run` | table.rs:683–823, :573–579, :619–622 | −160 |
| The read-everything fallback | table.rs:580–616, merged into one path | −15 |
| `in_partitions`, `partition_of`, the `partitions` field | table.rs:199–200, :289–292, :1364–1371, :1442–1460 | −40 |
| Partition plumbing in expand | expand.rs:118–120, :448 | −10 |
| `current_cells`, `set_current_cells` and the catalog table | db.rs:351–388, schema.rs:31 | −40 |
| `partition_hash`, `partition_of` (replaced by `fib`) and their test | partition.rs:9–18, :55–70 | −10 |
| `_check_env` | project.py:889–912 | −25 |
| Node-side compaction calls | commit.rs:359–361, system/writer.rs:154–156 | −5 |
| Docs: "Reruns read the appended rows", row-hash partitions | design.md §7, partitions.md | −20 |

**Added** (estimates): `fg_store::coverage` (digest, `uncovered`, carry) ≈ 170; catalog table and queries
≈ 50; compaction hook ≈ 20; stage fragment tracking and reader routing ≈ 70; the `covered` message ≈ 25;
env keying ≈ 35; the `drop_gone` rule and split threshold ≈ 15.

**Migration** (≈ 100): the legacy walker ≈ 30, deleted the release after; `kept_calls` with its
`kept_keys` and `latest_call` hooks ≈ 50; the `_t_*` alias ≈ 20.

**Total.** About −325 / +385, plus 100 for the migration. Step 1 misses §7's "deletes more than it adds"
by about 60 lines, and by about 30 once the legacy walker goes.

**Kept:** `merge_probe`; `OpCache::lookup`'s unindexed scan (store.rs:105–130), bounded by the entries
since the last index; `only_jobs_wrote` (table.rs:1616); `data_versions` (write.rs:44); the tail's
`after_pos`/`last_pos`.

## 4. Steps inside step 1
Every command runs under `timeout 120`, with no sleeps. Each step adds new tests and runs 2–3 affected
test files, never the full suite. Cluster cases run on `benches/cluster_sim.py` from a copied kit. Steps
1a and 1b ship in one release.

**1a. Labels and env keys.**
- Step 0's two B tests lose their `xfail`.
- Ops `a` (imports numpy) and `b` (imports nothing) in `envs/w`: after a numpy bump in that lock, `a`
  recomputes every row and `b` computes 0.
- A new docker digest recomputes only the ops that reach packages.
- The tts-benchmark package, copied under a new name and imported from there, computes 0 cells with no
  `keep=`.

**1b. Automatic per-call keep.**
- A project keyed by the legacy walker, with a default-argument op, a dataclass constant, a 1→N op, an
  N→1 Value read by `p.get` and by a worker, and a `_t_*` table: the new client computes 0 cells, and
  `p.get` returns the old Value.
- Editing the op afterwards recomputes it. Then the scratch-store run (1.4).

**1c. Coverage on one node.** `current_cells` goes.
- 1M rows: a rerun reads 0 rows (`fg.edges.read`) and 0 data files; with 1,000 appended, exactly those.
- 10 edited rows: a run reads only the fragments they moved to.
- Another op writing its column into the same fragments: a rerun of the first op reads 0 rows. `f(t.x,
  t.y)` changed to `f(t.y, t.x)`: every row recomputes.
- A struct field argument whose sibling field is retyped: the fragment is reread.

**1d. Deletes, carry, gc.**
- Delete 5 input rows of a stored row-local view and of a source arm: exactly those 5 rows disappear.
  Change an arm's WHERE column for 3 rows: exactly those 3 leave.
- 1M rows in 100 appends, a run, then `fg gc` (Purge): a rerun reads 0 rows.
- 1,000 rows appended, then 64 commits so compaction runs: a run reads at most one fragment.
- `del t["c"]` plus gc: `c`'s coverage rows are gone.

**1e. Readers.**
- A table with a 1→N op and a children column: a rerun reads 0 rows. An N→1 call that hits reads no
  input rows. `limit=100` reads as today.

**1f. Leases.** `in_partitions` goes.
- 2 nodes, 40 fragments, nothing new, after compaction: no lease is granted and 0 rows are read.
- 2 nodes, 1,000 appended rows: the job runs whole on the home node, with remote workers.
- The hand-off, lost-node and split-source-tail tests pass, and `fg.edges` shows no row computed twice.

## 5. Expected effect on `redesign-baseline.md` (estimates, measured at the end of step 1)

| Case | Baseline at 150 ms | After step 1 | Why |
|---|---|---|---|
| 2. Rerun, nothing new | 6.4 s, ≈ 41 RTT (10k–1M rows) | ≈ 3.5 s, the same at 1B rows, after compaction and on 2 nodes | the job ends at planning: no lease, no node start (≈ 4.5 s, redesign.md §4), no commits. Submit and planning stay (step 4) |
| 3. 1,000 appended (1M rows in 100 appends) | 6.66 s first row, 16.9 s done; 94 GETs at 0.2 ms | ≈ 47–57 GETs, first row ≈ −0.5 s | no old version is opened (table.rs:735), and one fragment is read |
| 3. Same after compaction, or on 2 nodes | not measured; every node reads every row (table.rs:689–694, :603) | as for one fragment | the carry, and one-node runs below the split threshold |
| 1, 4, 5. Boot, hand-off, throughput | 6.17 s, 16.4 s, 75.7 µs per row | unchanged | step 4 |

## 6. Assumptions and risks
- **The riskiest: per-field file paths catch every change of an argument.** Lance must keep a field's
  path when another field of the fragment is replaced, and every writer must create new UUID-named
  files: cells, compaction, upserts (write.rs:536–580), retype (handle/retype.rs) and `Merge`.
  Overlays are refused for exactly this reason. Three 1c cases test it (another op's write, the swapped
  parameters, a retyped sibling field), and every Lance upgrade reruns them.
- **`kept_calls` trusts the old cells.** That is the trust today's keys already gave them, and the cells
  last until the code changes, as with `keep=`.
- **Known costs:** a sliced refresh re-hashes the op's tables once; an input delete rereads the arm whole;
  no compaction runs during a split job.

## Changes while building
- **1.1, unresolvable imports.** They stay out of keys, as before, instead of failing planning:
  the speech example's ops import packages only their worker envs have (`nemo`,
  `faster_whisper`, `pyannote`), which the client cannot import.
- **1.1, moved packages.** Two more labels carried the module: the module of a function-level
  `from <project module> import x` (now blanked; `x` is followed), and a `functools.cache`
  helper, keyed by its pickle (now followed as code). With them, every op of tts-benchmark but
  those reading `__file__` or a module-named string keeps its key under a new package name.
- **1.2, where keying happens.** `key_base`/`key_rest` are computed when read, from the op's
  env (`p.worker` sets it on the ops it is given; `_run_request` sets it for ops named by
  string or through a graph, and builds the spec again when one changed). No explicit
  topological pass is needed: a Value argument reads its producer's key when hashed.
- **1.4, which calls migrate.** "Data under the old base" cannot be found for per-row ops whose
  cells live only in `cache:<op>` (no recipe, no `calls` row). The coordinator instead keeps a
  call when the legacy op key is in `ops` with `defined` before `keys_v2_since` and the new
  base has no recipe or call. The time check alone does not stop a worker lock bump from
  keeping a call (the legacy key never saw the worker env), so the client sends legacy keys
  only for ops whose worker env has the client lock's versions, which earlier releases
  required (`_check_env`). Docker ops therefore recompute once.
- **1.4, `_t_*` tables.** No alias: the coordinator renames `_t_<op>_<new base>` to the old name
  in the run request it plans (graph and targets), so the run reads and writes the old
  dataset and its catalog rows. The client keeps its own name for it.
- **Scratch-store run skipped.** tts-benchmark has no store path in its config; its data is
  the audio8 cluster's store on R2 (`s3://…`), which `cp -a` cannot copy. The migration is
  tested on test-mode stores written with `LEGACY_ONLY` (tests/test_cache.py).
- **1c, edits.** `t.update` does not move rows (`RewriteRows` is the upsert path): it rewrites
  the edited column's file of the row's fragment (`prepare_cells`). A run then rereads the
  fragments holding edited rows, not only the rows; their cells still hit. The test asserts
  that.
- **1c, scale.** The append case runs on 200k rows, not 1M (test mode, 120 s), and counts
  rows read with `fg.edges.read` rather than data-file requests.
- **1c, consumers.** A stage with a reader in the job, or a column not stored in the table
  (`store=False` read outside the stage, `Keep::Cache`), still reads every row; 1e adds
  readers.
- **1d, node compaction.** The `tables.appended` calls at commit.rs:360 and system/writer.rs:155
  stay: both run only without a commit log, i.e. in the coordinator's own process (test mode,
  the coordinator's system writer). Cluster nodes always have a log and never reach them.
  Deleting them would stop compaction in test mode.
- **1d, the hook.** No `on_rewrite` callback: `Tables` keeps the catalog `load_placement` gave
  it and `compact` carries coverage through it. Coverage rows carry the consumer's reads as
  field ids (`spec`), so the carry can digest the new fragments.
- **1d, deletes.** `drop_gone` is unchanged in 1d: a table with readers (views, source arms)
  still reads every fragment, so the full sweep stays right. It is limited to the reread
  fragments in 1e, with readers.
- **1d, compaction case.** 1,000 rows plus 64 one-row append-and-run steps (two compactions);
  no step reads more than 64 rows. Without the carry the step after a compaction reads 1,064.
  The Purge case reads 0 and fails without the carry too.
- **1f, small tables.** A split job leases fragments only when its tables hold at least two
  fragments per node; smaller tables keep the row split (`JobPlan.split_rows`), since a
  whole run on the home node did not use other nodes' workers (test_partitions). Labels in
  `fg.calls.partition` stay the root `_id` partition.
- **Measured at the end (100k rows, `benches/redesign_baseline.py rerun`, debug build).**
  Rerun with nothing new: 0.52 s at 0.2 ms, 5.6 s at 150 ms (baseline 6.4 s). 1,000 appended:
  first row 6.0 s, done 15.8 s at 150 ms (baseline 6.1 / 16.0 s). The ≈ 3.5 s rerun of §5
  needs the job to end at planning, which needs coverage read by the coordinator; not
  built. The time left is sequential round trips (submit 2.4 s at 150 ms), which step 4
  removes.
