# Fieldgraph architecture (proposal)

Diagrams of [design.md](design.md). The API is [api/fieldgraph.pyi](api/fieldgraph.pyi); section
numbers below refer to design.md.

## 1. The user's view: tables and nodes

Everything is an ordered, versioned table. Every node, whether Python or SQL, reads tables
and writes a table or a column of one. The shape of a Python node comes from its signature.

```
┌──────────────────────────┐                 ┌──────────────────────────┐
│ table `docs`             │                 │ table `sentences`        │
│ _id │ _pos │ text │ words│   1→N (yield)   │ _id │ _parent │ text     │
│ a   │ 0    │ ...  │ 2    ├────────────────>│ a:0 │ a       │ ...      │
│ b   │ 1    │ ...  │ 3    │   split(text)   │ a:1 │ a       │ ...      │
└──────┬───────────────────┘                 └────────────┬─────────────┘
       │ 1→1 (return): a column                           │ N→M (Iterable in, yield)
       │ docs["words"] = count(docs.text)                 v
       │                                     ┌──────────────────────────┐
       │                                     │ batches (unstored)       │
       │                                     └────────────┬─────────────┘
       │                                                  │ stream in
       v                                                  v
┌──────────────────────────┐                 ┌──────────────────────────┐
│ SQL view (p.view)        │                 │ trainer: yields Metric / │
│ filters, joins, UNION    │                 │ Checkpoint, returns the  │
│ FOR VERSION AS OF '<job>'│                 │ final value (.result)    │
└──────────────────────────┘                 └──────┬────────────┬──────┘
                                                    │ .of(Metric) │ .of(Checkpoint)
                                                    v             v
                                              table `metrics`   table `checkpoints`
```

| Signature | Shape | Calling the op gives |
| --- | --- | --- |
| `f(x) -> B` | 1→1 | a Column |
| `f(x) -> Iterator[B]` | 1→N | a Table (rows get `_parent`) |
| `f(xs: Iterable[A]) -> Iterator[B]` | N→M | a Table |
| `f(xs: Iterable[A]) -> B` | N→1 | a Value |
| `f(x, xs: Iterable[C]) -> B` | row + stream | a Column |

## 2. Processes

Every box is a process that speaks FGP, the fieldgraph protocol (section 6). The
coordinator serves no client data: a client's queries, uploads and downloads go to a node
runtime the coordinator picks. A query that reads only `fg.jobs`, `fg.ops`, `fg.recipes`,
`fg.tables` and `fg.workers` is answered by the coordinator from its catalog, with no node
runtime connected too. It does apply the rows that commit-log entries and edits
carry ([partitions.md](features/partitions.md)). A client that cannot reach that node
connects through the coordinator's relay, which passes the encrypted bytes on unread.

```
┌──────────────┐  plans, status, data_node   ┌──────────────┐
│ client       ├────────────────────────────>│ coordinator  │
│              │                             └──────┬───────┘
│              │                                    │ check_ticket
│              │  queries, uploads, blobs    ┌──────┴───────┐
│              ├────────────────────────────>│ node runtime │
└──────────────┘  (one-time ticket)          └──────────────┘
```

```
 ┌───────────────────────┐   ┌───────────────────────┐
 │ client (Python)       │   │ client (`fg sql`)     │
 │ p.run / p.sql / p.get │   │                       │
 └───────────┬───────────┘   └───────────┬───────────┘
             │ plans, status             │
             v                           v
 ┌─────────────────────────────────────────────────────┐        ┌─────────────────────────┐
 │ coordinator (Rust)                                  │        │ catalog                 │
 │ projects, recipes, op keys, versions, jobs, calls,  ├───────>│ Postgres (SQLite local) │
 │ leases, one commit sequence                         │        └─────────────────────────┘
 └───────┬──────────────────────────────────┬──────────┘
         │ leases, commits, heartbeats      │
 ┌───────v───────────────────────┐  ┌───────v───────────────────────┐
 │ machine A                     │  │ machine B                     │
 │ ┌───────────────────────────┐ │  │ ┌───────────────────────────┐ │
 │ │ node runtime (Rust)       │ │  │ │ node runtime (Rust)       │ │
 │ │ SQL (DataFusion), routing,│<├──┼─┤ same                      │ │
 │ │ cache probe, batching,    ├─┼──┼>│                           │ │
 │ │ commits                   │ │  │ │                           │ │
 │ └──┬──────────┬──────────┬──┘ │  │ └──┬──────────┬─────────────┘ │
 │    │ shared   │ memory   │    │  │    │          │               │
 │ ┌──v─────┐ ┌──v─────┐ ┌──v──┐ │  │ ┌──v─────┐ ┌──v─────┐         │
 │ │ worker │ │ worker │ │ ... │ │  │ │ worker │ │ worker │         │
 │ │ io ×32 │ │ gpu:asr│ │     │ │  │ │ trainer│ │ eval   │         │
 │ └────────┘ └────────┘ └─────┘ │  │ └────────┘ └────────┘         │
 └───────────────┬───────────────┘  └───────────────┬───────────────┘
                 │ Lance commits, blobs             │
                 v                                  v
 ┌───────────────────────────────────────────────────────────────────┐
 │ object store (`store`)                                            │
 │ Lance tables: rows, columns, cache entries, yields, read positions│
 │ blobs.lance: audio, checkpoints, large yielded state, by hash     │
 └───────────────────────────────────────────────────────────────────┘
```

**Deployment modes.** Each machine runs its workers as plain processes, Docker containers or
k3s pods (`fg node --runtime`); the layout above is the same in all three. Environments are
uv lockfiles built once per machine from a shared uv cache, and give the same keys in every
mode.

**Transports** are chosen at `Hello`. The messages are the same on every transport.

| Between | Transport |
| --- | --- |
| steps in the same process (SQL, fused graph steps) | direct call |
| a node runtime and its workers | shared-memory Arrow arena in host memory, Unix-socket fallback |
| machines | TCP with TLS and Arrow IPC framing |

## 3. A job, from `p.run` to committed rows

```
┌──────────────────────────────┐
│ p.run(targets)               │
│ client sends graph + targets │
└──────────────┬───────────────┘
               v
┌──────────────────────────────┐   rule 4: a listed table lists its producer and
│ plan (coordinator)           │   every column; listed nodes run live; unlisted
│ - op keys, call keys         │   steps are read as stored, at the version
│ - plan errors (follow+wait,  │   committed at job start (recorded in
│   diamonds, waits in loops,  │   fg.jobs.inputs); editable tables at their
│   upstream code changed or   │   latest version, live in a continuous job
│   a limit= sample upstream)  │
└──────────────┬───────────────┘
               v
┌──────────────────────────────┐
│ leases to node runtimes      │
└──────────────┬───────────────┘
               v
┌──────────────────────────────────────────────────────────────────────┐
│ node runtime pipeline per node: bounded in-memory queues             │
│                                                                      │
│  read input ──> probe cache ──hit──> (nothing to do)                 │
│                     │ miss                                           │
│                     v                                                │
│               dynamic batching (sort by cost, max_items / max_cost)  │
│                     │                                                │
│                     v                                                │
│               Batch ──> worker process ──> Result / Yield / Return   │
│                                                   │                  │
│                                                   v                  │
│               commit every ~10 s / ≥ 64 MB: outputs + cache entries  │
│               + read positions, after their blobs are durable        │
└───────────────────────────────────────────────────┬──────────────────┘
                                                    v
┌──────────────────────────────┐
│ new version = commit number  │   readable at once with p.sql and
│ (idempotent by row key)      │   FOR VERSION AS OF '<job or call>'
└──────────────────────────────┘
```

**Cache (section 4).**
- **Op key:** the code the op reaches, the versions of the packages it imports, `init`. Plain args enter the call and cell keys.
  Versions are automatic: formatting, comments and unreached code never change them.
- **Per-row nodes:** the row key is the op key plus that row's inputs.
- **Streaming nodes:** the call key is the op key plus the args plus the identity of each input.

So every key is known before the run, and rerunning an unchanged pipeline is all hits.
**Tables with writers (section 3.3).** `p.table(name, X)` adds `X` as a writer of the
table, named by the table it reads; its columns compute for the rows of every writer. An op
writer commits its rows into the table itself, each id prefixed with the writer's name; a
table writer's rows are copied by the view stage from that table's version diff. Rows of
writers a job does not run stay as committed:

```
┌──────────────────────┐ p.table("samples", spotify)  ┌──────────────────────────────────────┐
│ table `spotify`      ├─────────────────────────────>│ table `samples`                      │
│ _id 1, 2             │                              │ _id       │ _source │ _pos    │ mos  │
└──────────────────────┘                              │ spotify:1 │ spotify │ [1,0]   │ 2.0  │
┌──────────────────────┐ p.table("samples",           │ spotify:2 │ spotify │ [1,1]   │ 3.0  │
│ table `hf`           ├──── convert(hf.audio)) ─────>│ hf:1:0    │ hf      │ [2,0,0] │ 1.0  │
│ _id 1                │                              └──────────────────────────────────────┘
└──────────────────────┘                                samples["mos"] = mos(samples.audio)
```

**Streaming calls (section 3.5)** end in one of four ways:
- **hit:** nothing to do
- **continue:** inputs only grew
- **rewind:** a row the call had already read was edited
- **new call:** for example, a trainer retraining on new data

**Set-based views in a continuous job (section 3.7).** A stored set-based view over
editable tables, such as corrections joined to transcripts, runs again at each version
its inputs settle at:

```
┌─────────────────┐ edit  ┌───────────────────────┐ settled ┌──────────────────────┐
│ editable table  │ ────> │ table stage: computes │ ──────> │ view stage: runs the │
│ fixes, samples  │       │ and commits the cells │ version │ query, commits one   │
└─────────────────┘       │ of every edit it saw  │         │ whole view version   │
                          └───────────────────────┘         └──────────┬───────────┘
                                                                       │ deletes, then
                                                                       v changed rows
                                                            ┌──────────────────────┐
                                                            │ readers in the job   │
                                                            └──────────────────────┘
```

## 4. Streaming into a trainer

Steps listed in one run stream into each other, so the trainer starts on the first rows
long before ingest finishes. Each step runs at its own speed: a stored output is a table on
disk that readers consume at their own pace.

```
┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐
│ download │──>│ ASR      │──>│ cut      │──>│ denoise  │──>│ SQL view │──>│ trainer  │
│ io ×32   │   │ gpu      │   │ cpu      │   │ gpu      │   │ (filter) │   │ gpu ×8   │
└──────────┘   └──────────┘   └──────────┘   └──────────┘   └──────────┘   └────┬─────┘
      every arrow is a committed table: a fast step runs ahead on disk          │
                                                                                v
                                                     yields: metrics, checkpoints (tables)
                                                     resume=: restart from the last yield
                                                     count=8 without by=: one DDP call
```

**Two kinds of edges:**

```
stored (named)      producer ──commit──> [ table on disk ] ──read at own pace──> reader
                    the producer never waits; RAM holds 4 batches plus up to
                    64 MB per edge, the rest spills to local disk

unnamed or          producer ──[ bounded queue: rows / bytes ]──> reader
unstored edge       queue full → producer blocks → the stall moves upstream
                    until it reaches a stored step
```

| Resource | What bounds it |
| --- | --- |
| RAM in the node runtime | Every edge draws on one node budget: a stored edge spills to local disk past it, an unstored edge blocks its sender |
| RAM in a worker | The next `Batch` comes only after a `Result`, at most `concurrency` in flight |
| Local disk (blobs waiting to upload) | Bounded upload queue; a slow object store blocks the producer |
| Disk cache | Committed blobs are evicted (LRU) and can always be fetched again |
| Storage of stored outputs | Not bounded: it is the data you asked to keep |

When training is faster than its input, the trainer waits for rows. Its first pass over a
live input ends when the producer finishes.

## 5. Feedback loop (section 3.10, rl.py)

A table declared empty and filled later closes a loop. The whole loop runs as one node.

```
        ┌────────────────────────────────────────────────────────────────┐
        │ p.table("policy_ckpts")  ← declared, filled by the trainer     │
        └───────────────┬────────────────────────────────────────────────┘
                        │ live stream (players keep the newest checkpoint)
                        v
┌──────────────────────────────┐   ┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│ players ×64 (1→N, yield      ├──>│ fetch        ├──>│ advantage    ├──>│ batcher (N→M)│
│ Episode forever)             │   │ unstored     │   │ gpu, batched │   │ unstored     │
└──────────────────────────────┘   └──────────────┘   └──────────────┘   └──────┬───────┘
        ^                                                                       v
        │                                                               ┌──────────────┐
        └──────────────── run.of(Checkpoint) ───────────────────────────┤ trainer      │
                                                                        │ returns at   │
                                                                        │ `steps`: the │
                                                                        │ loop ends    │
                                                                        └──────────────┘
```

## 6. Storage layout (section 8)

```
<operator root>/                the store of `fg server --store`
└── <org>/<project>/            one project store (`store/` below) per project
<bucket uri>/                   an organization's own bucket (`fg store set ORG`)
└── <project>/                  one project store per project of that organization
                                (test mode: `store/` is the directory fg.project names)

store/
├── _fieldgraph.json            the reading contract: version, store_id, paths, column types
├── tables/<table>.lance        rows + computed columns as aligned fragments
│                               (_id, _pos, _job, _parent, _call, _cursor)
├── blobs.lance                 content-addressed blobs: one pack (fragment) per commit
├── cache/                      internal: cache entries, probed by key index
├── system/                     internal: fg.calls, fg.logs, fg.errors, fg.tracebacks
│                               (Lance)
└── logs/, _running/            internal: per-machine commit logs, test-mode job locks
catalog (Postgres)              projects, recipes, op keys, versions, jobs, leases,
                                store roots and which tables live in them, shares

<root>/                         another store root (`store=` a URI): its own
├── _fieldgraph.json            _fieldgraph.json, store_id,
├── tables/<table>.lance        the tables placed there,
├── blobs.lance                 the blobs they name,
└── cache/<op>.lance            and the caches of the ops that fill them
```

**Versions.**
- A version is a commit number.
- Appending rows stores only the new rows. Recomputing a column writes new files for the
  column and its cell keys in each fragment it touches; `fg gc` drops the old files (design §8, "Version cost").
- GC keeps the latest version, versions inside the retention window, and pinned jobs.

## 7. v1 vs scale-out (section 7)

Scale-out never changes what a user sees.

| | v1 (one machine → a few) | Scale-out (10–100 machines) |
| --- | --- | --- |
| Commits | one sequence via the coordinator | per-machine logs, fenced by lease generation |
| Placement | whole tables per node | 1024 partitions by root `_id`, leased and handed off |
| `by=` | 4096 buckets, each one call with its own state | same |
| Small files | one pack per commit in `blobs.lance` | same |
| Coordinator down | jobs wait | lease clocks pause; records rebuilt from logs |

## 8. Use cases: every line of code as a box

Each use case shows a short program with `[n]` markers and a diagram whose boxes carry
the same markers. Then a table shows what reruns when something changes.

```
┌──────────┐  a node that runs in this job      ──>  live: rows stream as they commit
╎ ........ ╎  a node read as committed, not run  ┄┄>  read at one fixed version
```

Lines that define ops and workers (`fg.op`, `p.worker`) add no box. They say how a box runs
(batching, GPU, process count), so they appear as notes beside the boxes.

| Who | Writes | Runs | Never writes |
| --- | --- | --- | --- |
| 8.1 Trains their own model on their own files | a table of files, a decode op, a trainer | all of it, streaming | storage, caching, checkpoint plumbing |
| 8.2 Prepares a dataset, then trains | a `@fg.graph` of preprocessing, a trainer, an eval column | everything, streaming into training | job ordering, "is step 2 done yet" |
| 8.3 Trains on data someone else prepared | one SQL view, a trainer | only the trainer | the preprocessing, or their workers |
| 8.4 Adds data and finetunes | one SQL view of new rows, a second trainer call | preprocessing of new rows + the finetune | bookkeeping of which rows were used |
| 8.5 Develops and debugs a pipeline | `limit=`, SQL over `fg.errors` | a small sample, then everything | separate dev/prod code paths |

### 8.1 Train your own model on your own files

The user has a folder of labeled videos and a training function.

```python
import fieldgraph as fg
from pathlib import Path
from mylib import Checkpoint, Metric, decode_clip, train       # plain Python, no fieldgraph

p = fg.project("vision")                                                         # [1]
decode = fg.op(decode_clip, batch=fg.Batch(max_items=16))                        # [2]
trainer = fg.op(train, resume="initial")                                         # [3]
p.worker("gpu", ops=[decode, trainer], gpu=1)                                    # [4]

clips = p.table("clips", [{"id": f.stem, "video": f, "label": f.parent.name}
                          for f in Path("data").glob("*/*.mp4")])                # [5]
clips["frames"] = decode(clips.video)                                            # [6]
run = trainer(clips, initial=Checkpoint("resnet18"), steps=10_000)               # [7]
p.table("checkpoints", run.of(Checkpoint))                                       # [8]
p.table("metrics", run.of(Metric))                                               # [9]

p.run(clips.frames, run).wait()                                                  # [10]
print(p.sql("SELECT step, value FROM metrics WHERE name = 'loss'").to_pandas())  # [11]
```

`train(examples: Iterable[dict], initial: Checkpoint, steps: int)` loops over `examples`,
yields `Metric` and `Checkpoint`, and returns the last checkpoint.

```
 [1] project "vision"   [10] p.run lists [6] and [7]: both run, streaming into each other

┌───────────────────────────────┐
│ [5] table clips (editable)    │  rows from the client; each video file uploaded once
│ id, video, label              │  as a content-addressed blob
└───────────────┬───────────────┘
                │ live
                v
┌───────────────────────────────┐  [2] batches of 16 rows, [4] on the gpu worker
│ [6] column frames             │  1→1, cached per row: op key + this video's hash
│ decode(clips.video)           │
└───────────────┬───────────────┘
                │ live: each committed row reaches the trainer at once
                v
┌───────────────────────────────┐  [3] after a crash, resumes from its last Checkpoint
│ [7] trainer call              │  one call; each `for` over clips is one epoch
│ train(clips, initial, steps)  │
└───────┬───────────────┬───────┘
        │ yields        │ yields
        v               v
┌───────────────┐ ┌───────────────┐
│ [8] table     │ │ [9] table     │ ┄┄> [11] p.sql: plain SQL over committed rows
│ checkpoints   │ │ metrics       │
└───────────────┘ └───────────────┘
```

| Then the user | `p.run(clips.frames, run)` recomputes |
| --- | --- |
| reruns unchanged | nothing: every key is a hit |
| `clips.append(100 new files)` | `decode` for 100 rows; the trainer retrains, because its input changed |
| sets `steps=20_000` | only the trainer, as a new call; `frames` are hits |
| edits `decode_clip` | `frames` for every row, then the trainer |
| runs `p.run(run)` alone | only the trainer, on committed `frames`; rows not decoded yet read as NULL |

### 8.2 Write preprocessing for a dataset, then train on it

The user prepares an HF speech dataset with library functions and trains Whisper while the
preprocessing is still running.

```python
import fieldgraph as fg
from library import asr, audio, sources, training
from library.types import Checkpoint, Model

p = fg.project("asr")                                                            # [1]
hf = fg.op(sources.hf_rows)                                                      # [2]
to_16k = fg.op(audio.normalize)                     # unnamed: recomputed, not stored  [3]
feats = fg.op(asr.features, batch=fg.Batch(max_items=64))                        # [4]
split = fg.op(training.assign_split)                                             # [5]
train_asr = fg.op(training.asr, stream=["examples", "validation"],
                  resume="initial_checkpoint")                                   # [6]
evaluate = fg.op(training.evaluate_asr, stream=["examples"])                     # [7]
p.worker("cpu", ops=[hf, to_16k, feats, split], cpu=4, count=16)                 # [8]
p.worker("train", ops=[train_asr], gpu=1, count=8, hosts="trainer")              # [9]
p.worker("eval", ops=[evaluate], gpu=1)                                          # [10]
WHISPER = Checkpoint(Model("whisper-training", "openai/whisper-small", revision="r1"))

@fg.graph
def prepare(dataset, revision):                                                  # [11]
    raw = p.table("raw", hf(dataset=dataset, revision=revision, split="train"))  # [12]
    raw["features"] = feats(to_16k(raw.audio, sample_rate=16_000, channels=1),
                            model=WHISPER.model)                                 # [13]
    raw["split"] = split(raw.speaker, seed=1, train_fraction=.95,
                         validation_fraction=.03)                                # [14]
    return {s: p.view(f"asr_{s}", """
                SELECT _id, _id AS id, audio, text, features FROM raw
                WHERE split = :s AND length(text) > 0""", params={"s": s})
            for s in ("train", "validation", "test")}                            # [15]

data = prepare("org/speech", "a1b2c3")                                           # [16]
run = train_asr(data["train"], data["validation"], initial_checkpoint=WHISPER,
                learning_rate=1e-4, steps=50_000, seed=0)                        # [17]
ckpts = p.table("asr_ckpts", run.of(Checkpoint))                                 # [18]
ckpts["eval"] = evaluate(ckpts, examples=data["test"])                           # [19]
p.run(*data.values(), run, ckpts.eval)                                           # [20]
```

```
 [20] lists the three outputs of [16] (each runs the steps it reads), the trainer and the eval column

╔═ [11] @fg.graph prepare: one stage; an output runs the steps it reads ═══════════╗
║ ┌────────────────────────────────┐                                               ║
║ │ [12] table raw                 │  one call yields every HF row, downloaded in  ║
║ │ hf("org/speech", "a1b2c3")     │  streaming mode; [8] cpu ×16                  ║
║ └───────────────┬────────────────┘                                               ║
║                 │ live                                                           ║
║                 v                                                                ║
║ ┌────────────────────────────────┐  [3] to_16k runs inside, never stored         ║
║ │ [13] column features           │  [4] batches of 64; .npy files become blobs   ║
║ │ feats(to_16k(raw.audio))       │                                               ║
║ └───────────────┬────────────────┘                                               ║
║                 v                                                                ║
║ ┌────────────────────────────────┐  by speaker: one speaker never lands in two   ║
║ │ [14] column split              │  sets                                         ║
║ └───────────────┬────────────────┘                                               ║
║                 v                                                                ║
║ ┌────────────────────────────────┐  SQL filters: rows pass through as they       ║
║ │ [15] views asr_train,          │  commit                                       ║
║ │ asr_validation, asr_test       │                                               ║
║ └──────┬──────────────────┬──────┘                                               ║
╚════════╪══════════════════╪══════════════════════════════════════════════════════╝
         │ train,           │ test
         │ validation       │
         v                  │
┌────────────────────────┐  │  [9] one DDP call with 8 ranks; rows dealt to ranks
│ [17] train_asr         │  │  first epoch streams; later epochs and every
│ yields Metric and      │  │  validation pass read what is committed by then
│ Checkpoint             │  │
└───────────┬────────────┘  │
            │ yields        │
            v               v
┌──────────────────────────────────────┐  [10] one evaluation per checkpoint row, each
│ [18] table asr_ckpts                 │  reading all of asr_test
│ [19] column eval = evaluate(...)     │
└──────────────────────────────────────┘
```

The first epoch arrives in dataset order, because a shuffle buffer only shuffles locally.
Later epochs read the committed table. To shuffle the first epoch fully, run the stage
first (`p.run(data["train"])`), then train in a second run.

| Then the user | Recomputes |
| --- | --- |
| reruns unchanged | nothing |
| changes the revision to `d4e5f6` | a new `hf` call; rows with the same id and audio keep their `features` (hits); the trainer retrains |
| changes the split seed | `split`, the views, the trainer and the eval; `features` are hits |
| changes `learning_rate` | the trainer and the eval only |
| fixes `evaluate_asr`, then `p.run(ckpts.eval)` | the eval of every committed checkpoint; nothing else |

### 8.3 Train your own model on data someone else prepared

A second person uses the team's speech project (`pipeline.py`). The team's tables are
already committed. This user doesn't import the team's code or start the team's workers.

```python
import fieldgraph as fg
import mylib                                     # the user's own code, as in 8.1

p = fg.project("speech")                         # the team's project              # [1]
my_train = fg.op(mylib.train, resume="initial")                                   # [2]
prosody = fg.op(mylib.prosody)                                                    # [3]
p.worker("mine", ops=[my_train, prosody], gpu=1, hosts="trainer")                 # [4]

team = p.sql("SELECT id FROM fg.jobs WHERE name = 'release-1'").to_pylist()[0]["id"]
rows = p.view("my_rows", """
    SELECT _id, clean_audio AS audio, processed.transcript AS text
    FROM parts FOR VERSION AS OF :team
    WHERE mos >= 4 AND disagreement <= 0.1""", params={"team": team})            # [5]
rows["pitch"] = prosody(rows.audio)              # own preprocessing on top        # [6]
run = my_train(rows, initial=mylib.Checkpoint("tiny"), steps=20_000)              # [7]
p.table("my_ckpts", run.of(mylib.Checkpoint))                                     # [8]
p.run(rows, run)                                                                  # [9]
```

```
 team's tables: committed, never run here
╭╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╮
╎ recordings ──> parts: clean_audio, mos, disagreement, processed, ...    ╎
╎ (YouTube, HF, 3 ASRs, denoiser, MOS, LLM: thousands of GPU hours)       ╎
╰╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┬╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╯
                                    ┆ read at the version of the team's job release-1 (fixed)
                                    v
                  ┌──────────────────────────────────┐
                  │ [5] view my_rows                 │  SQL only: filter + rename
                  │ mos >= 4, disagreement <= 0.1    │
                  └─────────────────┬────────────────┘
                                    v
                  ┌──────────────────────────────────┐  the user's own column on
                  │ [6] column pitch                 │  the team's data; cached
                  │ prosody(rows.audio)              │  per row like any other
                  └─────────────────┬────────────────┘
                                    │ live
                                    v
                  ┌──────────────────────────────────┐  [4] the user's own worker
                  │ [7] my_train call                │
                  └─────────────────┬────────────────┘
                                    v
                  ┌──────────────────────────────────┐
                  │ [8] table my_ckpts               │
                  └──────────────────────────────────┘
```

- **None of the team's GPU steps run.** `parts` isn't listed in `[9]`, so it's read as
  committed.
- **Reproducible.** With `FOR VERSION AS OF` the team's job named `release-1`, a rerun is
  all hits even after the team adds data. Without it, `[5]` reads the version committed when the job starts, and
  that version is recorded in `fg.jobs.inputs`.
- **Retention.** The version must survive garbage collection: the team's job, or this
  user's, calls `job.pin()`. Otherwise a later read raises `VersionGone`, never another
  version.

### 8.4 Add data, finetune on what the last model never read

This continues 8.2. New raw rows arrived; the user finetunes the last model on them only.

```python
import dataclasses

fresh = fg.op(dataclasses.replace)                                                # [1]
last = p.sql("SELECT _call FROM asr_ckpts ORDER BY _pos DESC LIMIT 1").to_pylist()[0]["_call"]  # [2]
new_rows = p.view("asr_train_new", """
    SELECT * FROM asr_train
    WHERE _id NOT IN (SELECT _id FROM asr_train FOR VERSION AS OF :call)""",
    params={"call": last})                                                        # [3]
start = fresh(run.result, state=None)
tuned = train_asr(new_rows, data["validation"], initial_checkpoint=start,
                  learning_rate=1e-5, steps=5_000, seed=0)                        # [4]
p.table("asr_ckpts_tuned", tuned.of(Checkpoint))                                  # [5]
p.run(data["train"], new_rows, start, tuned)                                      # [6]
```

```
┌──────────────────────────────┐
│ 8.2 [11] prepare (listed)    │  only the new raw rows compute; the old are hits
└──────────────┬───────────────┘
               v
┌──────────────────────────────┐        ╭╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╮
│ [3] view asr_train_new       │<┄┄┄┄┄┄┄╎ asr_train as call [2] read it ╎
│ rows the last call never read│        ╰╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╯
└──────────────┬───────────────┘        ╭╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╮
               │                        ╎ 8.2 [17] run: not listed, so  ╎
               v                        ╎ its committed result is used  ╎
┌──────────────────────────────┐        ╰╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌┬╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╯
│ [4] train_asr, a second call │<┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┘ [1] weights, fresh optimizer
│ lr 1e-5, 5 000 steps         │
└──────────────┬───────────────┘
               v
┌──────────────────────────────┐
│ [5] table asr_ckpts_tuned    │
└──────────────────────────────┘
```

The base model isn't retrained, because `run` isn't listed. Finetuning is an explicit
second call. A changed input never silently continues an old training run.

### 8.5 Develop and debug a pipeline

The program is the same as in 8.2; only the run lines change.

```python
job = p.run(data["train"], limit=200)                                             # [1]
print(p.sql("SELECT _id, error_type, message FROM fg.errors WHERE job = ?",
            [job.id]).to_pandas())                                                # [2]
print(p.sql("SELECT _id, text, split FROM raw LIMIT 20").to_pandas())             # [3]
print(job.progress().to_pandas())                                                 # [4]
p.run(*data.values(), run, ckpts.eval)                                           # [20]
```

```
┌──────────────────────────────┐   ┌──────────────────────────────┐
│ [1] stage on 200 source rows │──>│ [2] fg.errors: the failing   │
│ (limit= per root it reads)   │   │ rows, tracebacks, attempts   │
└──────────────┬───────────────┘   └──────────────────────────────┘
               │ committed like any run
               v
┌──────────────────────────────┐   ┌──────────────────────────────┐
│ [3] inspect with SQL         │   │ [4] progress: rows done,     │
│ (committed rows, any column) │   │ cached, failed, throughput   │
└──────────────┬───────────────┘   └──────────────────────────────┘
               │ fix code, repeat [1]: only the changed op recomputes
               v
┌──────────────────────────────┐
│ [5] full run: the 200 rows   │
│ are hits, the rest streams   │
└──────────────────────────────┘
```

Development runs and production runs use the same code. `limit=` only cuts the roots the
run reads: its sources and editable tables. The cells computed on the sample are hits of
the full run; calls and cells that read a whole input run again (design §3.9). A full run that would
read the sample of a step it does not list fails when planned and names the run to make.

## 9. An actor call (section 3.11)

The client sends each call straight to the node holding rank 0. The node runs it on every
rank at once and returns rank 0's reply on the same connection. The call log commits
behind the calls.

```
┌───────────────────────────┐ actor_call: method, args (blob hashes)  ┌──────────────────────────┐
│ client (Python)           ├────────────────────────────────────────>│ node A (rank 0's node)   │
│ f = t.forward_backward(b) │<────────────────────────────────────────┤ calls run in order,      │
│ f.result()                │   Reply: rank 0's return value          │ one at a time            │
│ keeps calls until their   │                                         └──┬────────┬────────┬─────┘
│ log rows commit           │                                            │ Rows   │ Rows   │ Rows
└─────────────┬─────────────┘                                            │(1 call)│(1 call)│(1 call)
              ┆ only when node A is unreachable:                         v        v        v
              ┆ the same connection, through the coordinator's relay  ┌────────┐┌────────┐┌────────┐
              v                                                       │ rank 0 ││ rank 1 ││ ...    │
┌───────────────────────────┐                                         │ Yield  ││ Yield  ││        │
│ coordinator               │                                         │ = Reply││ dropped││        │
└───────────────────────────┘                                         └────────┘└────────┘└────────┘
                                         in the background, every ~10 s or ≥ 64 MB:
┌───────────────────────────────────┐    commit of (method, args, reply, _pos)    ┌───────────────┐
│ table <name>: the call log        │<────────────────────────────────────────────┤ node A        │
│ readable in SQL; replay and       │                                             └───────────────┘
│ rewind compare calls with its rows│
└───────────────────────────────────┘
```

**Several machines.** A DDP actor of 8 ranks with `gpu=1, count=8` on two 4-GPU machines.
Each rank runs one streaming call whose rows are the calls; node B's ranks read them from
node A over the node-to-node TCP connection, like the stream of any remote call. A call is
done when every rank ran it, and only rank 0's `Yield` becomes the `Reply`.

```
┌────────┐actor_call/Reply┌──────────────────────────────┐ Read / Rows ┌──────────────────────────────┐
│ client ├───────────────>│ node A                       ├────────────>│ node B                       │
│        │<───────────────┤ ranks 0–3, one per GPU       │   (TCP,     │ ranks 4–7, one per GPU       │
└────────┘                │ rank 0 replies               │    TLS)     │ Yields dropped               │
                          └──────────────┬───────────────┘             └──────────────────────────────┘
                                         │ log commits             MASTER_ADDR = node A
                                         v
                          ┌──────────────────────────────┐
                          │ object store: table <name>   │
                          └──────────────────────────────┘
```

**After a crash.** The actor restarts from its last committed `resume=` value (any user
type; without `resume=`, from `__init__`), and replays the committed calls after it. The
client resends the calls it kept, in order: those the log holds come back as hits, the rest
run.
