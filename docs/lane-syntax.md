# `.tlane` / `.trun` / `.tvar` Language Specification

Fieldgraph separates pipeline **topology** (`.tlane`), **runtime/deployment** (`.trun`), and **environment variables & table seeds** (`.tvar`), with no imperative glue (`if`, `for`, closures, or side effects) between nodes.

---

## 1. File Separation & Lexical Rules

| Extension | Role | Allowed Top-Level Items |
|---|---|---|
| **`.tlane`** | Pure topology (graph structure & ops) | `import`, `from python(...) import ...`, `type`, `let`, `op`, `actor`, `fn`, `loop` |
| **`.trun`** | Runtime & deployment manifest | `import`, `type`, `project(...)`, `vars`, `tune`, `worker`, `storage`, `run` |
| **`.tvar`** | Scalar vars, secrets & table seeds | `name = expr` (scalars, `secret(...)`, inline row lists, `from_jsonl(...)`, `from_parquet(...)`, `from_store(...)`) |

Using a `.trun` keyword (`project`, `vars`, `tune`, `worker`, `storage`, `run`) in `.tlane`—or a `.tlane` keyword (`from python`, `let`, `op`, `actor`, `fn`) in `.trun`—is a static check error.

- **Keywords (18):** `project`, `vars`, `from`, `import`, `as`, `let`, `op`, `fn`, `return`, `loop`, `actor`, `sql`, `stream`, `tune`, `storage`, `worker`, `run`, `type`.
- **Opt-in persistence (assignment sigils on `let` and table columns):**
  - `=` — ephemeral (unstored, uncached; never enters `fg.tables`)
  - `~=` — cached only (per-cell/op cache, no persistent table)
  - `$=` — stored in project store (persisted + cached; enters `fg.tables`)
  - `*=` — stored + local worker NVMe `disk_cache`
- **Record literals:** `{ id: "p_01", difficulty: 0.45 }` (JSON-style `:`) or `{ device = "cuda", fp16 = true }` (`=`).
- **Durations & sizes:** `200ms`, `30s`, `10m`, `2h`; `4GB`, `24GB`.
- **Comments:** `// line comment`, `# line comment`, and `/* block comment */`.

---

## 2. Imports, First-Class `op` & `actor` Declarations (`.tlane`)

```tlane
// Python ops (local file or pinned git repo)
from python("github:tensorlane/utils@v1.4.0") import fetch_file, split_chunks, Embedder
from python("./ops/events.py") import route_events, Metric, Alert, VerbatimTranscriber, RewardScorer
from python("./ops/v2.py") import flag_v2 as flag_anomaly   // `as` sets stable op name

// Local .tlane modules and directory globs
import ./proxies.tlane
import ./models/* as models

// First-class configured stateful op (binds __init__ kwargs; calls bind __call__ args)
op nemotron_verbatim = VerbatimTranscriber(model = "nemotron-v1", spec = "verbatim")

// First-class long-lived stateful RPC actor (emits Node::Actor + binds __init__ & __call__)
actor reward_actor = RewardScorer(length_weight = 0.35, keyword_weight = 0.65)

// Remote Fieldgraph project table (read-only) & secrets
let remote_proxies = remote("http://moja-maszyna-rex.tailscale.ts.net/net").proxies
let api_key        = secret("OPENAI_API_KEY")
```

---

## 3. Tables, Inline Data, Spread Unions & Shorthand (`.tlane`)

Every table with computed columns is defined in **one** `{ ... }` block. Column references are always explicit `table.col` everywhere.

```tlane
// 1. Empty editable root table (create-only; mutated via `fg append` / `fg upsert` / `fg delete`)
let upstream_shards $= {
  id:         str
  dataset_id: str
  url:        str
  audio:      blob?
  vec:        tensor?
  tags:       list[str]
}

// 2. Inline data tables (automatically seeded into the table before execution)
let rl_prompts $= [
  { id: "p_01", prompt: "explain grpo", difficulty: 0.45 },
  { id: "p_02", prompt: "write rust",   difficulty: 0.80 },
]
let languages $= { code: str, name: str } = [
  { code: "en", name: "English" },
]

// 3. Multi-writer spread union + multi-column 1->1 destructuring + optional type check
let videos *= {
  from [...search(queries.query), ...remote_proxies],

  audio         = download(videos.url)
  (text, lang) $= nemotron_verbatim(videos.audio)   // 1 op -> 2 columns
  summary: str $= summarize_one(videos.text)        // explicit type contract
  title         = videos.meta.title                 // struct field projection
}

// 4. No-brace shorthands (when no extra computed columns are needed)
let sft_ckpts  $= sft_split[CheckpointRecord]
let metrics    *= [...sft_split[MetricRecord], ...grpo_split[MetricRecord]]
let rl_batches $= collate_rl(stream(rollouts), batch_size = 4)

// 5. Glob multi-writer across modular files
let all_metrics $= [...models.*.metrics]

// 6. Stored SQL view with computed columns attached
let cohort_findings $= {
  from sql`SELECT p._id, p.egfr, v.score FROM ${patients} p JOIN ${variants} v ON p._id = v.pid`
  renal_adjust $= calc_renal(cohort_findings.egfr)
}

// 7. Acyclic column-level DAG across blocks (docs.text -> vocab -> docs.tokens)
let docs $= {
  from raw_docs
  tokens $= tokenize(docs.text, vocab = vocab)
}
let vocab $= build_vocab(stream(docs.text))
```

**Primitive & compound types (for editable roots and optional contracts):**
`str`, `int`, `float`, `bool`, `bytes`, `blob`, `json`, `tensor`, `list[T]`, `T?` (nullable). For Python ops, types and record fields are inferred statically from Python AST / `.pyi`.

---

## 4. Compute Shapes

| Shape | Syntax | Output |
|---|---|---|
| **1→1** | `col $= op(t.x, t.y)` or `(a, b) $= op(t.x)` | Column(s) on `t` |
| **1→1 whole-row** | `col $= op(t)` | Column on `t` (row dict arg) |
| **1→N** | `from op(src.x)` or `from[key = "cid"] op(src.x)` (`key = none` for parent+idx) | Table |
| **Row + side-input** | `from op(exps, stream(corpus))` | Table (1 task per row of `exps`, reading all of `corpus`) |
| **N→M stream** | `from op(stream(src, by = "k"))` or `let t $= op(stream(src))` | Table |
| **N→1 reduction** | `let v $= op(stream(src))` or `op(stream(src.col))` | Value (supports multiple `stream(...)` args) |
| **0→N / 0→1 source** | `let t $= { from op(arg) }` / `let v $= op(arg)` | Table / Value |
| **Stateful op / actor** | `op m = Class(init_args)` / `actor a = Class(init_args)` | Op / Actor |

**Typed multi-output & generator return value:**
```tlane
let split   = route_events(stream(live_events, by = "user_id"))
let metrics *= {
  from split[Metric]
  p99 $= calc_p99(metrics.latency)
}
let alerts $= split[Alert]
let stats  $= split.return
```

---

## 5. SQL Views, Snippets, `fn` Groups & `loop` (`.tlane`)

- `${tbl}` interpolates table/view references; `${snippet}` interpolates reusable `sql` expressions or `fn` SQL helpers; `:name` binds typed SQL parameters.
- `tbl@"tag"` reads an immutable tagged version (`FOR VERSION AS OF`).

```tlane
let norm_text = sql`lower(trim(text))`
fn comparison_sql(src, group_col) {
  return sql`
    SELECT ${group_col} AS _id, count(*) AS n, avg(score) AS avg_score
    FROM ${src}
    GROUP BY ${group_col}
  `
}
let model_cmp $= comparison_sql(decisions, sql`model`)

// Compare current version against a tagged baseline
let diff_v14b = sql`
  SELECT 'v14b' AS ver, name, value FROM ${mv_metrics@"ctc-v14b-baseline"}
  UNION ALL
  SELECT 'curr' AS ver, name, value FROM ${mv_metrics}
`

// Graph group (pure wiring)
fn enrich(src) {
  let out $= {
    from extract_items(src.body)
    score $= score_clip(out.audio)
  }
  let report $= build_report(stream(out))
  return (out, report)
}
let (us_out, us_report) = enrich(us_videos)

// Feedback loop (only place where cyclic dependencies are allowed)
let al = loop {
  let preds = {
    from unlabeled
    y = predict(preds.text, model = model)
  }
  let labeled $= {
    from [...seed_labels, ...select_uncertain(stream(preds))]
  }
  let model $= train_model(stream(labeled))
}
```

---

## 6. Variables & Table Seeds (`.tvar`)

`.tvar` files provide environment-specific scalar variables, secrets, and table seeds (inline rows, JSONL, or Parquet). Scalar `.tvar` values substitute into identifier lookups and `env(...)` calls during lowering; table seeds merge with inline `.tlane` tables (with `.tvar` and CLI `--var-file` overriding earlier definitions).

```tlane
// dev.tvar
gpu_count = 0
store_uri = "s3://bucket/dev"
hf_token  = secret("HF_TOKEN")

seed_queries = [
  { id: "q_01", query: "distributed training", language: "en", max_clips: 3 },
]
gold_eval = from_jsonl("./gold_eval.jsonl")
big_eval  = from_parquet("./gold_eval.parquet")
cases     = from_store("cases")
```

---

## 7. Runtime, Tuning, Workers & Runs (`.trun` — Never Invalidates Cache Keys)

```tlane
// dev.trun
import ./train_rl.tlane
vars ./dev.tvar

project("ultradata", store = env("FG_STORE", default = store_uri))

// Single or bulk tune; can target op names, fn.* scopes, or specific let bindings
tune nemotron_verbatim(
  batch   = Batch(max_items = 64, max_cost = 8192, cost = "audio.duration_s", wait = 50ms),
  retries = 3,
  timeout = 30s,
  profile = "gpu",
)
tune [clean, normalize, score_clip](batch = Batch(max_items = 64), retries = 2)
tune reward_actor(resume = "state", idle = 10m, retries = 1, timeout = 200ms)

// Custom store URI, secondary indexes & documentation
storage chunks(store = "s3://bucket/chunks", index = ["chunk_id"], doc = "Document chunks")

// Worker pools (supports fn.* / call.* op refs and .tvar / env() sizing overrides)
worker gpu_pool(
  ops   = [nemotron_verbatim, enrich.*, al.*],
  vram  = 16GB,
  cpu   = 4,
  ram   = env("GPU_MEM", default = 24GB),
  count = env("GPU_COUNT", default = 2),
  hosts = env("GPU_HOSTS", default = ["gpu-*"]),
)

// Named run presets
run nightly(chunks, model_cmp, keep = [fetch_file])
run baseline(mv_runs, mv_metrics, tag = "ctc-v14b-baseline")
run repair(chunks.emb, refresh = { nemotron_verbatim = failed_rows })
run sample(chunks, limit = 100)
run live(metrics, alerts, follow = true)
```

**Store Resolution, Worker NVMe Cache & Zero-Copy Table Aliasing:**
- **One store per environment (`FG_STORE`):** When `--store` is not passed on the CLI, `fg` resolves the store in order: `--store` → `project(..., store = ...)` → `FG_STORE` env var → `~/.fieldgraph/<project>`.
- **Automatic worker NVMe cache:** Mark hot tables with `*=` or `storage t(disk_cache = true)` to pin their Lance fragments in the local worker NVMe `disk_cache` without splitting stores.
- **Name-independent `derivation_key` aliasing:** Every derived table and view has a structural BLAKE3 `derivation_key` computed from its upstream inputs, ops, constants, and SQL (ignoring derived variable names). Renaming `let a $= ...` to `let b $= ...` (or sharing the same derivation across files in one store) zero-copy aliases `b` to `a`'s materialized Lance fragments with 0 storage bytes copied and 0 Python op calls, and `fg status` reports `b` as `InSync`.

---

## 8. Schema Types, Structural Subtyping & `fg codegen`

`.tlane` (and `.trun`) files can declare record schemas and union aliases with `type`, import them across files with `import ./types.tlane`, bind editable root tables directly to a record type, and use them in typed stream splits:

```tlane
type Clip {
  id:       str
  audio:    blob
  text:     str
  language: str?
  tags:     list[str]
  meta:     dict[str, float]?
}

type MetricRecord { id: str, stage: str, step: int, loss: float, accuracy: float }
type CheckpointRecord { id: str, step: int, path: str }
type TrainEvent = MetricRecord | CheckpointRecord

let clips *= Clip
let enriched *= Clip {
  utmos $= predict_mos(enriched.audio)
}
let metrics *= { from sft_split[MetricRecord] }
```

- **Structural subtyping (`fg check`):** When passing a table (`clips` or `stream(clips)`) or record literal to a Python op whose parameter is annotated with a `TypedDict`, `@dataclass`, `NamedTuple`, or `Protocol`, `fg check` checks fields structurally (width subtyping: extra columns and different class names are allowed; `int` satisfies `float`; `blob` and `bytes` are interchangeable; `T` satisfies `T?`; missing required fields or incompatible types fail).
- **Pure-Python file generation (`fg codegen`):** Generates a single zero-dependency Python types file from a `.tlane` entry file and all transitive `import`ed `.tlane` files:
  ```sh
  fg codegen types.tlane --out ./my_pkg/schema.py [--style dataclass|typeddict]
  ```
  Default `--style` is `dataclass` (preserves runtime `type(x).__name__` for typed stream splits); `--style typeddict` emits `TypedDict` classes.
- **Type hygiene (`fg check`):** Rejects 1-field wrapper `type`s, `status`+`error`/`reason` wrappers, and nesting depth > 2 (flatten structs or normalize `list[Struct]` into a child table). Warns when a `type` mixes heavy payloads (`path`/`blob`/`bytes`/`tensor`) with 4+ other fields, or when downstream consumers read disjoint subsets of a struct column's fields.

### 9. SQL View Hygiene (Enforced by `fg check`)

To keep the DAG readable and per-source caching intact, `fg check` rejects SQL escape hatches that bypass Fieldgraph's dataflow model:
1. **No `UNION` / `UNION ALL` in `sql` views** — define each branch as its own view/table and combine them with a multi-writer spread: `let x $= [...a, ...b]`.
2. **No `fn` returning `sql\`...\`` directly** — `fn` is strictly for grouping and reusing pipeline subgraphs (`let ...; return table_or_tuple`), never for SQL expression shorthands; write SQL expressions inline.
3. **No `UNNEST`/`LATERAL` in `--strict` mode** — emit child rows from a 1→N generator op so every row gets a first-class `_id` and cell-cache key.
4. **No single-letter SQL table aliases in `--strict` mode** — write descriptive aliases (`FROM ${training_v0_segments} seg JOIN ${training_v0_encoder_features} feat ...`), never cryptic `s` / `f` / `v`.
