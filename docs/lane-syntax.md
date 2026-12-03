# `.lane` Language Specification (v1)

`.lane` is a declarative dataflow language for Fieldgraph. It separates Python op implementations, table schemas/content, and cluster placement/tuning, with no imperative glue (`if`, `for`, closures, or side effects) between nodes.

---

## 1. Lexical & Binding Rules

- **Keywords (15):** `project`, `from`, `import`, `as`, `let`, `fn`, `return`, `loop`, `actor`, `sql`, `stream`, `tune`, `storage`, `worker`, `run`.
- **Single binding keyword:** `let` binds tables, views, values, stateful ops, actors, and SQL snippets.
- **Opt-in persistence (single-char assignment sigils):**
  - `=` — ephemeral (unstored, uncached; never enters `fg.tables`)
  - `~=` — cached only (per-cell/op cache, no persistent table)
  - `$=` — stored in project store (persisted + cached; enters `fg.tables`)
  - `*=` — stored + local worker NVMe `disk_cache`
- **No syntax overloading:**
  - `=` is for keyword arguments (`key = "id"`, `vocab = vocab`) and record/dict literals (`{ device = "cuda", fp16 = true }`).
  - `:` is **exclusively** for type annotations (`id: str`, `score: float?`).
- **Durations & sizes:** `200ms`, `30s`, `10m`, `2h`; `4GB`, `24GB`.
- **Comments:** `// line comment` and `/* block comment */`.

---

## 2. Project Header, Imports, Remote, Secrets & Env

```lane
project("ultradata", store = env("FG_STORE", default = "s3://bucket/ultradata"))

// Python ops (local file or pinned git repo)
from python("github:tensorlane/utils@v1.4.0") import fetch_file, split_chunks, Embedder
from python("./ops/events.py") import route_events, Metric, Alert
from python("./ops/v2.py") import flag_v2 as flag_anomaly   // `as` sets stable op name

// Local .lane modules and directory globs
import ./proxies
import ./models/* as models

// Remote Fieldgraph project table (read-only)
let remote_proxies = remote("http://moja-maszyna-rex.tailscale.ts.net/net").proxies

// Secrets (name only enters cache keys) and non-secret runtime params/env
let api_key   = secret("OPENAI_API_KEY")
let run_date  = param("DATE", default = "2026-12-03")
let gpu_count = env("GPU_COUNT", default = 4)
```

---

## 3. Tables, Columns & Column-Level DAG

Every table is defined in **one** `{ ... }` block. Column references are always explicit `table.col` everywhere (no `.col` shorthand, no bare column names).

```lane
// 1. Empty editable root table (create-only; never wiped by fg run)
//    Mutations happen externally via `fg append` / `fg upsert` / `fg delete`.
let upstream_shards $= {
  id:         str
  dataset_id: str
  url:        str
  audio:      blob?
  vec:        tensor?
  tags:       list[str]
}

// 2. Literal root table + 1->1 computed columns
let srcs $= {
  from ["https://a.example", "https://b.example"]

  html ~= fetch_file(srcs.value, key = api_key)
  size  = bytes_len(srcs.html)
}

// 3. Multi-writer table + multi-column 1->1 destructuring + optional type check
let videos *= {
  from search(queries.query)
  from remote_proxies

  audio         = download(videos.url)
  (text, lang) $= transcribe(videos.audio)       // 1 op -> 2 columns
  summary: str $= summarize_one(videos.text)     // explicit type contract
  title         = videos.meta.title              // struct field projection
  packed        = pack([videos.title, videos.text], { src = videos.url })
}

// 4. Glob multi-writer across modular model files (no edits when adding models/arch31.lane)
let all_metrics $= {
  from models.*.metrics
}

// 5. Stored SQL view with computed columns attached
let cohort_findings $= {
  from sql`SELECT p._id, p.egfr, v.score FROM ${patients} p JOIN ${variants} v ON p._id = v.pid`
  renal_adjust $= calc_renal(cohort_findings.egfr)
}

// 6. Acyclic column-level DAG across blocks (docs.text -> vocab -> docs.tokens)
let docs $= {
  from raw_docs
  tokens $= tokenize(docs.text, vocab = vocab)
}
let vocab $= build_vocab(stream(docs.text))
```

**Primitive & compound types (for empty editable roots and optional contracts):**
`str`, `int`, `float`, `bool`, `bytes`, `blob`, `json`, `tensor`, `list[T]`, `T?` (nullable). For Python ops, types and record fields are inferred statically from Python AST / `.pyi` (falling back to dynamic Arrow inference for untyped ops).

---

## 4. Compute Shapes

| Shape | Syntax | Output |
|---|---|---|
| **1→1** | `col $= op(t.x, t.y)` or `(a, b) $= op(t.x)` | Column(s) on `t` |
| **1→1 whole-row** | `col $= op(t)` | Column on `t` (row dict arg) |
| **1→N** | `from op(src.x)` or `from[key = "cid"] op(src.x)` (`key = none` for parent+idx) | Table |
| **Row + side-input** | `from op(exps, stream(corpus))` | Table (1 task per row of `exps`, reading all of `corpus`) |
| **N→M stream** | `from op(stream(src, by = "k"))` | Table |
| **N→1 reduction** | `let v $= op(stream(src))` or `op(stream(src.col))` | Value (supports multiple `stream(...)` args) |
| **0→N / 0→1 source** | `let t $= { from op(arg) }` / `let v $= op(arg)` | Table / Value |
| **Stateful class** | Inline `Class(init_args)(row_args)` or reuse `let m = Class(init_args)` | Op |

Op-level routing never mixes into Python function kwargs: `by = "..."` lives on `stream(...)`, non-default `key = "..."` lives on `from[key = ...]` (default `"id"` is omitted), and `resume = "..."` lives in `tune`.

**Typed multi-output & generator return value (zero `_t_*` ghost tables):**
```lane
// `=` is ephemeral -> runs once, never registered in fg.tables
let split = route_events(stream(live_events, by = "user_id"))

let metrics *= {
  from split[Metric]                // or split["metrics"] / split[0]
  p99 $= calc_p99(metrics.latency)
}

let alerts $= {
  from split[Alert]
  severity $= score_alert(alerts.msg)
}

let stats $= split.return           // generator return value (Value)
```

---

## 5. SQL Views, Reusable Snippets & Version Tags (`@"tag"`)

- `${tbl}` interpolates table/view references; `${snippet}` interpolates reusable `sql` expressions or `fn` SQL helpers; `:name` binds typed SQL parameters.
- `tbl@"tag"` reads an immutable pinned/tagged version (`FOR VERSION AS OF`).

```lane
// Reusable SQL snippet & parameterized SQL helper
let norm_text = sql`lower(trim(text))`
fn comparison_sql(src, group_col) {
  return sql`
    SELECT ${group_col} AS _id, count(*) AS n, avg(score) AS avg_score
    FROM ${src}
    GROUP BY ${group_col}
  `
}

let model_cmp $= comparison_sql(decisions, sql`model`)
let voice_cmp $= comparison_sql(decisions, sql`voice`)

// Compare current version against a tagged baseline
let diff_v14b = sql`
  SELECT 'v14b' AS ver, name, value FROM ${mv_metrics@"ctc-v14b-baseline"}
  UNION ALL
  SELECT 'curr' AS ver, name, value FROM ${mv_metrics}
`

// Freeze a dataset snapshot for reproducible experiments
let frozen_runs $= {
  from run_experiment(experiments, stream(train_clips@"corpus-2026-12"))
}
```

---

## 6. Graph Groups (`fn`), Feedback Loops (`loop`) & Actors (`actor`)

```lane
// Graph group (pure wiring; stored tables inside prefix by call binding, e.g. us.out / eu.out)
fn enrich(src) {
  let out $= {
    from extract_items(src.body)
    score $= score_clip(out.audio)
  }
  let report $= build_report(stream(out))
  return (out, report)
}
let (us_out, us_report) = enrich(us_videos)
let (eu_out, eu_report) = enrich(eu_videos)

// Feedback loop (only place where cyclic dependencies are allowed)
let al = loop {
  let preds = {
    from unlabeled
    y = predict(preds.text, model = model)
  }
  let labeled $= {
    from seed_labels
    from select_uncertain(stream(preds))
  }
  let model $= train_model(stream(labeled))
}

// Long-lived stateful RPC actor (resume/idle configured in tune)
let reranker = actor RerankService(model = al.model)
```

---

## 7. Placement, Storage, Tuning & Runs (`deploy.lane` — Never Invalidates Cache Keys)

```lane
// Single or bulk tune; can target op names, fn.* scopes, or specific let bindings
tune embed(
  batch   = Batch(max_items = 64, max_cost = 8192, cost = "audio.duration_s", wait = 50ms),
  retries = 3,
  timeout = 30s,
  profile = "gpu",
)
tune [clean, normalize, score_clip](batch = Batch(max_items = 64), retries = 2)
tune route_events(resume = "cursor", retries = 3)
tune select_uncertain(resume = "step")
tune reranker(resume = "state", idle = 10m, retries = 1, timeout = 200ms)

// Custom store URI, secondary indexes & documentation
storage chunks(store = "s3://bucket/chunks", index = ["chunk_id"], doc = "Document chunks")

// Worker pools (supports fn.* / call.* op refs and env() sizing overrides)
worker gpu_pool(
  ops    = [embed, enrich.*, al.*],
  env    = "docker://ghcr.io/org/ml@sha256:012345...",
  gpu    = 1,
  cpu    = 4,
  memory = env("GPU_MEM", default = 24GB),
  count  = env("GPU_COUNT", default = 2),
  hosts  = env("GPU_HOSTS", default = ["gpu-*"]),
)

// Named run presets (targeting a writer/split writes into its downstream multi-writer tables
// without triggering unrelated sibling writers)
run nightly(chunks, model_cmp, keep = [fetch_file])
run baseline(mv_runs, mv_metrics, tag = "ctc-v14b-baseline")
run repair(chunks.emb, refresh = { embed = failed_rows })
run sample(chunks, limit = 100)
run live(metrics, alerts, follow = true)
```
