# Fieldgraph vs Dagster

A comparison of Fieldgraph ([design.md](../design.md), [architecture.md](../architecture.md),
[pipeline.py](../../examples/speech/pipeline.py)) with Dagster 1.13 (released April 2026). Dagster facts come
from its documentation and release notes as of October 2026; sources are listed at the end.

**The two are at different stages.** Dagster is a production system. Fieldgraph is a design:
its runtime does not exist, and its speech library is tested on CPU only (GPU backends,
downloads and DDP have not run). The tables mark this:

| Mark | Meaning |
| --- | --- |
| ✅ | Dagster: shipped |
| ◆ | Fieldgraph: designed, not built |
| ◐ / ◇ | Partial or different shape (Dagster / Fieldgraph) |
| ❌ | Not supported |
| — | Not a meaningful comparison |
| *(preview)* | Dagster feature marked preview or labs in its docs |

## 1. Summary

| | Dagster | Fieldgraph |
| --- | --- | --- |
| What it is | Orchestrator for data assets: decides when to run which asset, records what happened | Dataflow engine: computes tables cell by cell, streams between steps, stores versions |
| Unit of work | An asset or a partition of one; logic inside it is your code | A row (1→1, 1→N), or a streaming call (N→M, a trainer) |
| Unit of caching | Last materialization of an asset/partition; staleness from `code_version` / `data_version` | Each computed cell, keyed by op key + input values; versions kept within retention or when pinned |
| Data between steps | I/O managers write outputs; a downstream step loads them after the upstream step finishes | Committed tables; downstream reads rows as they commit, except where it needs complete inputs (set-based SQL, model Values) |
| Data access | Your storage and query engines; the catalog holds metadata | SQL over every table and retained version |
| Triggering | Schedules, sensors, Declarative Automation, backfills, UI | `p.run`; continuous jobs whose never-ending sources act as schedules and sensors |
| ML training | An asset or op; checkpoints and metrics through metadata, MLflow/W&B, Pipes or Ray | A generator: yields become tables, `resume=` restarts from the last checkpoint, DDP via `count` |
| UI | Lineage, catalog, runs, logs, health, Insights | `fg ui`: the pipeline graph with live per-op counters, estimated rows/s and cache hits; the rest through SQL over system tables |
| Integrations | Hundreds (dbt, Snowflake, Spark, Databricks, Airbyte, Fivetran, Sling, dlt, Ray (community), …) plus Pipes | Python ops; DataFusion SQL; external Iceberg/Delta/Parquet snapshots. No connectors: other engines need hand-written ops |
| Maturity | Production, large community, Dagster+ cloud | Design; CPU-tested library code, no runtime |

**In short:** Dagster orchestrates coarse assets and leaves the data plane to other tools,
often Spark, a warehouse or Ray. Fieldgraph is a data plane for fine-grained ML pipelines
with orchestration built from its own primitives. Its advantage is specific: per-cell
caching without partition bookkeeping, dynamic GPU batching across rows, versions queryable
in SQL, and streaming into training when the models a stage depends on are already
committed. Dagster is ahead on everything operational, and it exists.

## 2. Architecture

### Dagster (OSS)

```
┌──────────────────────┐   ┌──────────────────────┐   ┌──────────────────────────────┐
│ webserver (UI +      │   │ daemon (schedules,   │   │ code location servers (gRPC) │
│ GraphQL), replicas ok│   │ sensors, run queue,  │   │ one per code location; serve │
│                      │   │ automation); 1 only  │   │ definitions                  │
└──────────┬───────────┘   └──────────┬───────────┘   └──────────────────────────────┘
           │ launch                   │ dequeue
           v                          v
┌──────────────────────────────────────────────┐
│ run coordinator → run launcher               │  new process / container / k8s pod / ECS
└──────────────────────┬───────────────────────┘
                       v
┌──────────────────────────────────────────────┐
│ run worker: walks the job graph              │
│ executor: each step in a process / pod /     │
│ Celery / Dask / Docker / ECS task            │
└──────────┬──────────────────────┬────────────┘
           │ events               │ outputs via I/O managers
           v                      v
┌──────────────────────┐  ┌──────────────────────────────────────┐
│ instance storage     │  │ your storage: files, S3, Snowflake,  │
│ runs, event log,     │  │ DuckDB, BigQuery, …                  │
│ schedules (Postgres) │  │                                      │
└──────────────────────┘  └──────────────────────────────────────┘
```

- Configuration is split three ways: `dagster.yaml` for the instance, `workspace.yaml` for
  the code locations, and run config per run.
- Storage, executors and run launchers are all swappable.

### Fieldgraph

```
┌──────────────┐     ┌──────────────────────────────┐     ┌──────────────────────┐
│ client       │────>│ coordinator: catalog, keys,  │────>│ Postgres / SQLite    │
│ p.run, p.sql │     │ versions, leases, 1 commit   │     │ catalog              │
└──────────────┘     │ sequence (control only)      │     └──────────────────────┘
                     └──────────────┬───────────────┘
                                    │ leases
          ┌─────────────────────────┴─────────────────────────┐
┌─────────v──────────────────────┐                 ┌──────────v─────────────────────┐
│ node runtime per machine (Rust)│<── TCP/Arrow ──>│ node runtime                   │
│ SQL, cache probe, batching,    │                 │                                │
│ commits; workers over shared   │                 │                                │
│ memory                         │                 │                                │
└─────────┬──────────────────────┘                 └──────────┬─────────────────────┘
          └────────────────────────┬──────────────────────────┘
                                   v
          ┌────────────────────────────────────────────────────┐
          │ object store: Lance tables (rows, columns, cache,  │
          │ yields, read positions) + content-addressed blobs  │
          └────────────────────────────────────────────────────┘
```


### Architectural differences that matter

| Topic | Dagster | Fieldgraph |
| --- | --- | --- |
| Who owns the data | You: I/O managers write to your storage; Dagster stores events and metadata | The engine: outputs are versioned Lance tables it writes; other tools read them through a published layout, only Fieldgraph writes |
| Step boundary | A step finishes, its output is written, then dependents start | Rows flow on as they commit; stored edges never block the producer; set-based SQL and Values wait for complete inputs |
| Process model | Run worker plus a process/pod per step by default; in-process executor runs a job in one process | Long-lived worker processes per machine; models load once; dynamic batching across rows |
| Data transport | Through storage (pickle files, warehouse tables) | Shared memory on one machine, Arrow over TCP between machines, blobs by hash |
| Scheduling state | Daemon (one replica) runs schedules, sensors, automation and the run queue | Coordinator keeps continuous jobs running across restarts |
| Failure recovery | Op `RetryPolicy`, run retries, re-execution from failure or of all steps | Per-row retries; commits idempotent by row key (at-least-once execution, exactly-once results; slow ops commit per row, so a crash repeats only rows in flight); `resume=` for generators |
| Other languages | Pipes runs external processes (subprocess, k8s, Databricks, EMR, Spark, JS, …) and reports back | Sketched: any process speaking the worker protocol can serve ops; no SDK designed yet |
| What you operate | Webserver, daemon, code servers, Postgres, a run launcher | Coordinator + Postgres, a Rust node runtime per machine (as processes, Docker or k3s), an object store, and building the system first |

## 3. Features

### 3.1 Modelling a pipeline

| Feature | Dagster | Fieldgraph |
| --- | --- | --- |
| Data asset as the main object | ✅ `@asset`, `multi_asset`, `AssetSpec`, graph-backed assets | ◆ table / column / view |
| Task-style graphs | ✅ ops, graphs, jobs | ◇ `@fg.graph` groups nodes; every node produces data |
| Per-row computation | ◐ inside your asset (often Ray Data or Spark) | ◆ 1→1 ops become cached columns |
| One input → many outputs | ✅ `DynamicOut` + `map`/`collect` | ◆ a yielding function: 1→N rows with `_parent` |
| N→M streams (batchers, dedup, quotas) | ◐ inside one asset (e.g. a Ray pipeline) | ◆ `Iterable` parameter + yield; `by=` routes keys to processes |
| SQL steps | ◐ dbt, warehouse and DuckDB integrations (mature) | ◆ `p.view` (DataFusion); row-local SQL streams |
| Database-view style assets | ◐ virtual assets *(preview)* | ◆ views are ordinary nodes |
| External / non-Python code | ✅ Pipes | ◇ sketched in the protocol |
| Reusable building blocks | ✅ Components + `dg` CLI, YAML definitions | ◇ Python packages exporting ops and graphs |
| Configuration | ✅ Pydantic `Config`, resources, run config | ◇ plain arguments and `init=`; they enter cache keys |
| Secrets | ✅ resources and env vars | ◆ `fg.secret` |

### 3.2 Incrementality, caching, versions

| Feature | Dagster | Fieldgraph |
| --- | --- | --- |
| Skip unchanged work | ◐ staleness from `code_version` + upstream `data_version`; `AutomationCondition.code_version_changed()` and dependency conditions automate rematerialization; caches the last value | ◆ automatic: only cells whose key is missing compute. Costs: set-based SQL recomputes in full when an input changes (cheap; early cutoff downstream); keys take ~1–2 TB at 1B rows |
| Granularity | Asset or partition | Cell (row × column), or call for streaming nodes |
| Partitions | ✅ time, static, dynamic, 2-D; ≤100,000 per asset recommended for UI load times | — rows are the unit; a slice is a view |
| Backfills | ✅ per partition or single-run (`BackfillPolicy`), UI date pickers | ◇ `p.run`: missing cells compute; slices via views |
| Process only new data | ✅ new partitions, `on_missing`, sensors | ◆ appended rows are the only misses; streaming calls continue |
| Data versions | ◐ a hash per materialization; data versioning comes from your storage (Delta, Iceberg, Lance) recorded as metadata | ◆ committed states are addressable in SQL within retention; `job.pin()` keeps them; a removed version raises `VersionGone` |
| Reproduce a training set | ◐ store the table snapshot id as metadata and query it | ◆ a call id names exactly the rows it read |
| Lineage | ✅ asset graph, column lineage for some integrations | ◆ per row: `_parent`, `_call`, `_job`, `_cursor`, `fg.jobs.inputs` |
| Code change detection | ◐ explicit `code_version`; without one, every run counts as a new version | ◆ automatic, no hand-written versions: the code each op reaches plus the versions of the packages it imports; formatting, unrelated edits and CUDA/driver changes never invalidate; code reached only dynamically is not followed (warning) |
| Non-deterministic steps | — | ◇ the cache records what ran; reruns are not proven equal |

### 3.3 Execution and scale

| Feature | Dagster | Fieldgraph |
| --- | --- | --- |
| Streaming between steps | ◐ between assets: no (batch); inside one asset: your engine (e.g. Ray Data streams) | ◆ listed nodes stream; waits where a node needs complete input; order across `UNION ALL` of live sources depends on timing |
| Dynamic batching for GPU models | ◐ your code or Ray `map_batches` | ◆ cost-sorted batches across rows, OOM halving |
| Model loaded once | ◐ per process; Ray actors or a model server for long-lived models | ◆ class `__init__` once per long-lived worker |
| Several models on one GPU | ◐ `multi_asset`, or Ray fractional GPUs | ◆ workers serving several ops; `gpu=` fractions |
| Executors | ✅ in-process, multiprocess, Docker, k8s, Celery, Dask, ECS | ◇ own node runtime running workers as processes, Docker containers or k3s pods; uv envs built once per machine from a shared cache; no auto-scaling |
| Concurrency limits | ✅ run queue, pools across runs, executor and tag limits | ◇ worker `count` per project |
| Distributed training | ◐ through Pipes, k8s, Databricks or Ray | ◆ `count=N` without `by=` is one DDP call |
| Resume a long job | ✅ retry policies, re-execute from failure; the failed step restarts | ◆ generators restart from their last yield; finished cells are hits; online trainers continue over new data, epoch trainers retrain |
| Feedback loops (actor-learner RL) | ◐ inside one asset (e.g. on Ray); not across assets | ◇ across nodes, run as one node; nothing inside a loop is cached on its own; timing-dependent |
| Row order as data | — | ◆ logical `_pos`, except across `UNION ALL` of live sources |
| Hot keys | — | ◇ one hot `by=` key is one process |

### 3.4 Automation and operations

| Feature | Dagster | Fieldgraph |
| --- | --- | --- |
| Schedules | ✅ | ◇ a clock source in a continuous job; no schedule UI |
| Sensors | ✅ incl. asset and run-status sensors | ◇ a polling source (`resume=` keeps what it saw); run-status sensors are views over `fg.jobs` |
| Declarative automation | ✅ `AutomationCondition` (`eager`, `on_cron`, `on_missing`, `code_version_changed`, …) | ◇ continuous jobs consume new rows (eager-like) |
| Freshness | ✅ freshness checks; ◐ new `FreshnessPolicy` *(preview)* | ◇ a `store=False` view over `fg.jobs` plus an alerting op |
| Data-quality checks | ✅ asset checks, blocking checks stop downstream, data-contract guide; partitioned checks *(preview)* | ◇ row checks are columns filtered in views; a gate is an N→1 op the trainer waits on; no check reporting |
| UI | ✅ lineage graph, run timeline, logs, launchpad | ◐ `fg ui`: graph, live counters, throughput estimates, ops and errors per box; no run timeline, logs view or launchpad |
| Catalog, alerts, health, Insights | ✅ (Dagster+) | ◇ alerts and cost reports as SQL; no catalog UI |
| Logs | ✅ structured event log, compute logs | ◆ `fg.logs`, `job.logs(follow=True)` |
| Per-row errors | ◐ in your asset code, reported by checks | ◆ `fg.errors`: failing rows recorded and skipped, others commit |
| Testing | ✅ `materialize()` in process, unit tests | ◆ test mode: a local-store project runs in-process with production semantics |
| Multi-user / access control | ✅ Dagster+ RBAC, branch deployments | ◇ per-organization tokens, TLS, host policies, read-only table shares across organizations; no roles within an organization |
| Hosted offering | ✅ Dagster+ Serverless and Hybrid, Terraform provider, MCP server *(preview)* | ❌ |

## 4. pipeline.py in Dagster, modelled the way an experienced user would

| pipeline.py | Dagster equivalent | Difference |
| --- | --- | --- |
| Ingest (`yt_videos`, HF datasets, `recordings`) | Assets with dynamic partitions per ingest batch (YouTube snapshot, HF dataset × revision, or day), well under 100,000 partitions | Comparable; Dagster gives backfill and partition UI |
| Per-row GPU columns (`asr_1`, `denoise`, `mos`, …) | One asset per stage running Ray Data: actor pools load models once, fractional GPUs colocate models, `map_batches` batches, stages stream inside the asset; an anti-join against the output table skips rows already done | Similar throughput is reachable. Fieldgraph adds per-cell keys tied to code and inputs (Dagster: `code_version` set to the model id plus the anti-join) and cost-sorted batching with OOM halving |
| `"clean"` worker with several models on one GPU | `multi_asset` or one Ray pipeline | Comparable |
| Streaming ingest → `train_tts` | `train_tts` runs after `tts_train` is materialized, or streams inside one large Ray asset | In pipeline.py the `"all"` run also waits: phonemization needs the final G2P model and the prompt classifiers need trained models. Streaming into training happens once those are committed |
| Trainer yields `Checkpoint` / `Metric` | Training asset with checkpoints and metrics in MLflow/W&B or as metadata | Fieldgraph keeps them as tables next to the data |
| Eval per checkpoint | An asset that evaluates unevaluated checkpoints, or dynamic partitions added by the training asset | Comparable |
| `finetune_new` (rows the last call never read) | Record the training table's snapshot id as metadata; anti-join against that snapshot (Delta/Iceberg/Lance) | A few lines in both; Fieldgraph records it automatically |
| Training-data gate | Blocking asset check before `train_tts` | Comparable |
| SQL views | dbt or DuckDB assets | Dagster's dbt integration is mature |
| `RUNS` (`all`, `new-audio`, `train-tts`, …) | Asset selections + jobs, UI, schedules, sensors, backfills | Dagster is ahead |
| `p.sql` over results | Your warehouse or query engine | Fieldgraph keeps data, cache and history in one queryable store |

## 5. Where each is stronger

**Dagster:**
- **Operations:** UI, lineage graph, catalog, alerts, run history, launchpad.
- **Automation:** schedules, sensors, declarative conditions, freshness, backfill UX.
- **Ecosystem:** dbt, warehouses, Spark/Databricks, ingestion tools, Ray, and Pipes.
- **Data quality:** asset checks, including blocking checks.
- **Deployment:** k8s/ECS/Docker launchers, a hosted offering, RBAC, branch deployments.
- **It exists,** at scale, with documentation and support.

**Fieldgraph (as designed):**
- **Per-cell incrementality without partitions:** adding 100 files computes their cells;
  changing one op recomputes its column and whatever reads it.
- **Dynamic GPU batching across rows** in long-lived workers, several models per GPU.
- **Versions are data:** SQL time travel within retention, and "exactly the rows this
  training call read".
- **Training as a generator:** checkpoints and metrics are tables, resume is generic, DDP is
  `count`.
- **Feedback loops across nodes,** such as actor-learner RL.
- **One store and one query language** for inputs, outputs, cache and history, readable by
  other tools.

**Fieldgraph's known costs and limits** (design.md §4, §7, §10):
- set-based SQL waits for complete inputs and recomputes in full when one changes; there is
  no incremental `GROUP BY`
- joins of two live inputs wait
- code reached only dynamically, data files and system tools must be passed as arguments to
  enter keys
- cache keys and retained versions cost storage (~1–2 TB of keys at 1B rows)
- execution is at-least-once: after a crash, external side effects of the rows in flight can
  repeat (slow ops commit per row; `_id` serves as an idempotency key)
- one hot `by=` key is one process; no auto-scaling
- it has to be built (design.md §12)

## 6. Other tools to weigh

- **Ray Data**, alone or under Dagster (dagster-ray is community-supported and early),
  competes directly for the per-row GPU data plane: streaming execution, actor pools,
  fractional GPUs. It has no per-cell cache or table versions of its own.
- **Table-centric engines with incremental computed columns** (e.g. Pixeltable) overlap with
  Fieldgraph's table model. Not reviewed here.
- **Table formats** (Delta, Iceberg, Lance) give versioning to any orchestrator; Fieldgraph
  uses Lance internally.

## 7. Recommendations for Fieldgraph

1. **Benchmark against Dagster + Ray Data** on the per-row GPU stages of pipeline.py before
   building: throughput, GPU utilization, rerun cost after a model swap. That is the real
   alternative, not Dagster alone.
2. **Interoperate rather than compete on operations.** A Dagster asset can call
   `p.run(...).wait()` and attach `fg.jobs` ids as metadata. Decide which system owns
   schedules: Dagster-triggered runs are batch, Fieldgraph continuous jobs keep their own
   durability.
3. **A read-only UI over the system tables** covers runs, lineage, errors and metrics
   without new API. `fg ui` draws the graph with live counters; runs, logs and metrics
   views are not built.
4. **Make automatic versions explainable.** `fg.ops.reaches` lists what each op's key
   followed; a UI that diffs two versions answers "why did this recompute", and the
   definition-time warning catches code reached only dynamically.
5. **Keep per-row state out of the coordinator** (design.md §7). It is what lets rows, not
   partitions, be the unit at 1B rows.

## Sources

- [Dagster docs overview](https://dagster.io/docs)
- [Dagster 1.13 release blog](https://dagster.io/blog/dagster-1-13-octopuss-garden)
- [OSS deployment architecture](https://dagster.io/docs/deployment/oss/oss-deployment-architecture)
- [Asset versioning and caching](https://dagster.io/docs/guides/build/assets/asset-versioning-and-caching)
- [Partitioning assets](https://dagster.io/docs/guides/build/partitions-and-backfills/partitioning-assets)
- [Backfilling data](https://dagster.io/docs/guides/build/partitions-and-backfills/backfilling-data)
- [Declarative Automation](https://dagster.io/docs/guides/automate/declarative-automation)
- [Asset checks](https://dagster.io/docs/guides/test/asset-checks)
- [Freshness policies (labs)](https://docs.dagster.io/guides/labs/freshness)
- [Dagster MCP (labs)](https://docs.dagster.io/guides/labs/dagster-mcp)
- [Dagster Pipes](https://dagster.io/docs/guides/build/external-pipelines)
- [I/O managers](https://dagster.io/docs/guides/build/io-managers)
- [Dynamic graphs](https://dagster.io/docs/guides/build/ops/dynamic-graphs)
- [Managing concurrency](https://dagster.io/docs/guides/operate/managing-concurrency)
- [Run executors](https://dagster.io/docs/guides/operate/run-executors)
- [Components](https://dagster.io/docs/guides/build/components)
- [Release highlights (releases.sh, third-party)](https://releases.sh/dagster/dagster/highlights)
