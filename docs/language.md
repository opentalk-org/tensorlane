# Tensorlane Language Specification (`.tlane`)

Complete syntax, type system, static rules, and Stage-1 `DesiredGraph` lowering for `.tlane` pipeline files (`tl-lang`).

## 1. Design Principles
- **Pure declarative dataflow topology:** `.tlane` files describe *what should exist* (Stage 1 `DesiredGraph`) — no imperative control flow (`if`, `for`, `while`, closures, mutation, or side effects).
- **Uniform `let` bindings:** every table and constant uses `let` (zero `pub` keyword). Variable names stay ephemeral inside `tl-lang`'s `SourceMap` (renaming any `let` on compute/SQL/union/inline/file tables causes zero cache breaks); external services, `tl pin`, `@dep` imports, and CLI target any table uniformly by **repo + `.tlane` path + variable name** (`<file>.tlane:<var>` or `<repo>:<file>.tlane:<var>`).
- **One definition per table:** every table is declared once in one `{ ... }` block (`from` inside `{ ... }`). Columns cannot be appended from outside its block.
- **Explicit qualification everywhere:** column references are always `table.col` (or `alias.table.col` for imported `.tlane` modules).
- **Two write-time persistence forms:** stored by default (`=`) and ephemeral (`temp`, never uploaded, statically banned in SQL).
- **SQL is the only relational DSL:** filtering, joins, grouping, windows, and projections use `` sql`...${table}...` ``; no custom query DSL exists.
- **1 Project = 1 Git repository (full-repo parsing):** every `.tlane` file, every `.py` file, and every Rust op crate — including all transitive `.tlane`, local `.py`, and Rust (`#[path]`, `include!`, `Cargo.toml` `path`) imports — MUST live inside the Git repo root (or locked `@dep` Git commits in `tl.lock`; zero `../` or host filesystem paths). On every command (`tl check`, `tl lsp`, `tl ui`, `tl sql`, `tl plan`, `tl run`, `tl pin`, `tl diff`), `tl-lang` compiles **all non-gitignored `.tlane` files across the entire repository** together, producing `1` or `N` independent or connected pipeline graphs in `DesiredGraph`. Repo-wide settings live in `tl.toml`/`tl.local.toml`/store config, while per-op/actor/loop/edge runtime hints live file-scoped in `.tlane` via `tune` (and never enter `op_hash`).

---

## 2. Lexical Structure

- **Comments:** `// line comment` and `/* block comment */`. Comments never affect `op_hash`.
- **Identifiers:** `[a-zA-Z_][a-zA-Z0-9_]*`. Leading `_` is reserved for system columns (`_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, `_source`).
- **Reserved type & keyword names:** primitive type names (`str`, `int`, `float`, `bool`, `bytes`, `blob`, `tensor`, `timestamp`, `list`) and keywords (`from`, `import`, `as`, `pkg`, `type`, `let`, `temp`, `op`, `actor`, `deterministic`, `fn`, `return`, `loop`, `until`, `stream`, `sql`, `secret`, `key`, `tune`, `true`, `false`, `none`) cannot be shadowed as variable or type identifiers.
- **Literals & operators:**
  - `int`: `42`, `1_000_000` (unsigned tokens; negative numbers use unary `-`)
  - `float`: `3.14`, `3e-4`, `1.5e-2` (unsigned tokens; negative floats use unary `-`)
  - `bool`: `true`, `false`
  - `none`: null/absent value
  - `duration` / `size`: `500ms`, `30s`, `5m`, `2h` (`float` seconds); `64KB`, `32MB`, `2GB` (`int` bytes)
  - `str`: `"utf-8 string"`
  - `sql` template: `` sql`SELECT ... FROM ${table} WHERE x >= ${min_len}` `` (multi-line; `${expr}` interpolates a table ref or scalar binding/literal; `` \` `` and `\${` escape backticks / literal `${`)
  - `list`: `[a, b, c]`
  - `record` literal: `{ id: "p_01", text: "Hello", difficulty: 0.45 }`
  - Binary precedence (lowest → highest): `||` < `&&` < `== !=` < `< <= > >=` < `+ -` < `* /` < unary `! -` (all binary operators left-associative).

---

## 3. Types (`type`) & Schema Inference

### Primitive & Compound Types
| Type | Meaning |
| --- | --- |
| `str`, `int`, `float`, `bool`, `bytes` | Standard scalar primitives (`int` = i64, `float` = f64) |
| `blob` | `pathlib.Path`-compatible binary/directory handle (`>64 KiB` auto-offloaded to `blobs/`, 52-byte descriptor) |
| `tensor` | Dense numeric tensor (`tensor` or fixed `tensor[f32, 1024]`) |
| `timestamp` | UTC microsecond timestamp |
| `list[T]` | Shallow 1-level list (`T` must be a primitive or flat `type` containing no nested `list` — **no `list[list[...]]`**) |
| `T?` | Nullable `T` (at most 1 level — **no `T??`**) |
| `TypeName` | Flat record (`type Name { ... }`) or output-only sum union (`type Event = A \| B`) |

### Strict Op & Record Typing Restrictions (Zero `dict`, Zero `Any`, Shallow Only)
To keep Parquet schemas columnar, SQL queryable, and generated Python/Rust structs exact:
- **Zero `dict`, `dict[...]`, `Any`, or `total=False`:** completely banned in `.tlane` types, Python signatures, and Rust structs.
- **Flat records only:** `type Name { ... }` fields may only contain primitives, `blob`, `tensor`, `timestamp`, shallow `list[Primitive]` (or `list[FlatRecord]` whose fields contain no lists), or `T?` (no deep recursive trees or nested `list[list[...]]`).
- **Explicit typed op signatures everywhere:** every op argument and return value in Python/Rust must have a concrete primitive or generated `@dataclass` / `#[derive(Record)]` annotation (no untyped `*args` / `**kwargs` wildcards; tuples like `(a, b)` are only for multi-column returns; passing a whole table row e.g. `clips` matches structurally if all required fields exist on that table).
- **Unions are output-only:** `type Event = A | B` is strictly for multi-type yielding ops routed via `s[EventType]` (`sft_split[MetricRecord]`), never as `1->1` op input columns.

### `type` Declarations (Single Source of Truth -> Generated Python & Rust Types)
All structured record schemas and sum/union types are declared in `.tlane` via `type`:
- `tl check --codegen` generates matching typed Python dataclasses (e.g. `ops/_types.py`) and Rust `#[derive(Record)]` structs (e.g. `ops/dsp/src/types.rs` scoped to types used by that Rust crate or imported modules).
- `tl check` enforces that generated files are up to date and every imported Python/Rust op uses exact matching typed signatures — **no bare `dict`, no `dict[...]`, no `Any`, no `total=False`, and no macro-generated or unresolved Rust type aliases**.

```tlane
type SeedQuery {
  key id:    str            // optional primary key for upsert
  query:     str
  max_clips: int
}

type MetricRecord {
  step:     int
  loss:     float
  accuracy: float?
}

type CheckpointRecord {
  step:     int
  weights:  blob
  val_loss: float
}

// Union type for multi-type yielding ops
type TrainEvent = MetricRecord | CheckpointRecord
```

---

## 4. Imports

Every external symbol used in a `.tlane` file must be imported explicitly (no implicit global flattening):

```tlane
// Local Python ops/types (virtual path anchored at Git repo root)
from "ops/embed.py" import (
  EmbedModel,
  words as split_words,
  shout,
)

// Local Rust ops/types (virtual path anchored at Git repo root; built via GitVfs into cache/builds/)
from "ops/dsp/src/lib.rs" import (
  resample,
  vad_segment,
)

// Locked external Git dependency alias (declared in tl.toml [deps], pinned in lockfile)
from "@utils/nlp.py" import clean_text

// Locked third-party package (pinned in uv.lock / Cargo.lock)
from pkg "my_audio_lib.ops" import extract_f0

// Sub-pipeline .tlane modules & cross-repo dataset imports (direct, aliased, glob, or locked `@dep`)
import "types.tlane"
import "models/bge.tlane" as bge
import "models/*.tlane" as models
import "@audio_prep/pipeline.tlane" as prep     // consumes upstream tables zero-copy when dep `store` enabled
```

Rules:
- Repo-relative imports must stay inside the Git root: paths starting with `/` or escaping root via `..` or symlinks (or targeting gitignored `.py`/`.rs` files) are static errors (`from ..pkg import x` inside Python is allowed only when staying inside the repo root).
- `import "types.tlane"` exposes top-level definitions of that file directly; `import "models/*.tlane" as models` (glob imports require `as alias`) namespaces them (`models.*.metrics`); `import "@dep/..." as alias` imports schemas and read-only upstream tables (addressed by repo + `.tlane` path + variable name when `store` is enabled on `[deps.<dep>]`). Direct imports do not re-export transitively across files.

---

## 5. `let` Bindings: Constants, Secrets, External Files & Ops

Everything is bound with `let` directly in `.tlane` (no `[vars]` in `tl.toml`, no `--var` overrides; only `secret("NAME")` values inject at runtime):

```tlane
// Pure constants & encrypted secrets (secret values come from `tl secret` and never enter `op_hash`)
let lr: float     = 3e-4
let model_name    = "bge-m3"
let prompt_prefix = "Summarize: "
let hf_token      = secret("HF_TOKEN")

// Raw external files (optional generated `type` check)
let raw_audio: RawAudio = parquet("data/sample_audio.parquet")
let prompts: PromptRow  = jsonl("data/prompts.jsonl")

// Configured op (constructor args bound separately from per-row args; operational `tune` hints never enter `op_hash`)
op embedder = EmbedModel(model = model_name, normalize = true)
op trainer  = TrainOp(lr = lr)

// First-class long-lived stateful RPC actor (uncached unless marked `deterministic actor`)
actor reward_actor = RewardScorer(length_weight = 0.35, keyword_weight = 0.65)
deterministic actor tokenizer_actor = FastTokenizer(vocab = "bge-m3")
```

---

## 6. Table Definitions (All 5 Uniform Forms via `let` / `temp let`)

All tables use `let` (anonymous `H(op, inputs)` in engine/storage). Default `=` is **stored**; `temp` marks **ephemeral** (streamed only, never uploaded, statically banned in SQL). External services and `tl pin` address any table strictly by **repo + `.tlane` path + variable name** (`<repo>:<file>.tlane:<var>`).

### Form 1 — Editable Root Input Tables (Supports `append`, `upsert`, `delete`)
Empty manual input tables fed by external services (`tl.open("<repo>:<file>.tlane:<var>").append(...)`) distinguish queues by canonical `root_id = H(repo_rel_path, var_name)` without exposing `let` names inside compute caches:

```tlane
let seed_queries = SeedQuery

let hf_sources = {
  key id:  str
  dataset: str
  split:   str
}

let orders = Order {
  fee_cents = compute_fees(orders.qty, orders.price_cents)
}
```

### Form 2 — Inline Literal Rows (Record Lists & 1-Column Scalar Lists)
```tlane
let rl_prompts = [
  { id: "p_01", prompt: "Explain caching", difficulty: 0.45 },
  { id: "p_02", prompt: "Explain Arrow",   difficulty: 0.65 },
]

// Primitive/scalar lists act as a 1-column (`value`) inline table when read in `from` / `stream` / `sql`
let stop_words = ["um", "uh", "er"]
```

### Form 3 — Derived / Compute Table (`from` inside `{ ... }`, `1->1`, `temp`, `1->N`, `Source`, `N->1`/`N->M`, Multi-Type Split)
```tlane
// Derived table with `from` inside `{ ... }`, ephemeral `temp` column, destructuring, typed col, kwargs
let clips = {
  from vad_segment(raw_audio.path, raw_audio.speaker, min_duration_s = 0.4)

  temp pcm               = decode_pcm(clips.audio)         // streamed only, never uploaded, banned in SQL
  snr_db                 = compute_snr(clips.pcm)
  (transcript, cer)      = transcribe(clips.pcm, clips.speaker, token = hf_token)
  clean_txt              = clean_text(clips.transcript)
  embedding: list[float] = embedder(clips.clean_txt)
}

// 1->N with explicit child-key option (`from[key = ...]`)
let words = {
  from[key = none] split_words(docs.text)
  loud = shout(words.word)
}

// Source op (0->N, no upstream table)
let crawled = {
  from crawl_docs(seed = "https://example.com")
}

// N->1 and N->M streaming consumers via `stream(target, by=, count=, resume=, ranks=)`
let total = letters(stream(words.word))

let curated_clips = speaker_quota_dedup(
  stream(clips, by = "speaker", resume = "state"),
  max_per_speaker = 4,
)

let batches = pack_batch(stream(clips.embedding, count = 1024, ranks = 4)) // 1-column primitive yield exposes `value` (usable directly in `stream(batches)`)

// Multi-type yield routing (`op[RecordType]`): runs once, routes typed records to separate tables
let sft_split  = train_sft(stream(batches), lr = lr, steps = 12)
let sft_metrics = sft_split[MetricRecord]
let base_ckpts  = sft_split[CheckpointRecord]
```

For an unkeyed stream, `ranks = n` assigns successive rows to ranks in round-robin order. With `by`, all rows of a key stay on the same rank. The `count` window applies within each group. Rank assignment is deterministic and affects the operation hash. The number of concurrent workers depends on available capacity.

Acyclic cross-table column dependencies are allowed (`docs.text -> vocab -> docs.tokens`):
```tlane
let docs = {
  from raw_docs
  tokens = tokenize(docs.text, vocab = vocab.table)
}

let vocab = build_vocab(stream(docs.text))
```

### Form 4 — Spread / Glob Union (`[...a, ...b]` or `from [...a, ...b]`)
Zero-copy union sharing one unified schema and retaining `_source` writer lineage:

```tlane
let all_metrics = [...models.*.metrics, ...sft_metrics]

let ckpts = {
  from [...base_ckpts, ...grpo_split[CheckpointRecord]]
}
```

### Form 5 — SQL-Backed Table (`` sql`...` `` or `from sql\`...\`` inside `{ ... }`)
Full read-only DataFusion `SELECT` (CTEs, joins, `GROUP BY`, `WINDOW`, `ORDER BY`, `LIMIT`, `json ->`/`->>`, `map_concat`). Attach Python/Rust columns directly inside `{ ... }`:

```tlane
let high_snr_clips = sql`
  SELECT _id, id, speaker, audio, transcript, snr_db, embedding
  FROM ${curated_clips}
  WHERE snr_db >= 12.0 AND cer <= 0.15
`

let code_docs = {
  from sql`
    SELECT _id, doc_id, body, clean
    FROM ${corpus}
    WHERE domain = 'code' AND word_count >= ${min_words}
  `
  ast = analyze_python_ast(code_docs.body)
}
```

Time-travel version references inside expressions or SQL:
```tlane
let prev_metrics = metrics@v1                  // ref/tag snapshot
let previous_left = series.left@v1             // only the selected loop output
```

---

## 7. Reusable Graph Macros (`fn`), Feedback Loops (`loop`) & Live Streams (`follow`)

### Pure Compile-Time Graph Macros (`fn`)
Expanded statically during Stage 1 lowering into normal `OpNode`s (zero runtime overhead, no recursion):

```tlane
fn audio_qc_stage(src, min_duration) {
  let clips = {
    from vad_segment(src.audio, src.speaker, min_duration_s = min_duration)
    temp pcm = decode_pcm(clips.audio)
    snr_db   = compute_snr(clips.pcm)
  }
  let summary = summarize_qc(stream(clips))
  return (clips, summary)
}

let (audio_clips, qc_summary) = audio_qc_stage(raw_audio, 0.4)
```

### Encapsulated Feedback Loops (`loop`)
Encapsulates the feedback cycle inside one `OpKind::Loop { body, stop_cond, max_iters, bindings }` node so the outer `DesiredGraph` stays a strict DAG (`max_iters` belongs in `.tlane` `loop(max_iters = N)`, while `keep_checkpoints` lives in `tune rl { keep_checkpoints = N }`):

```tlane
let rl = loop(max_iters = 200) until rollout_stats.mean_reward >= 0.90 {
  let rollouts = {
    from generate_rollouts(stream(rl_prompts), ckpts = stream(ckpts), group_size = 4)
    reward = reward_actor(rollouts.prompt, rollouts.response)
  }
  let rollout_stats = summarize_rewards(stream(rollouts))
  let rl_batches    = collate_rl(stream(rollouts), batch_size = 4)
  let grpo_split    = grpo_step(stream(rl_batches), ckpts = stream(ckpts), lr = 0.12)
  let ckpts = {
    from [...base_ckpts, ...grpo_split[CheckpointRecord]]
  }
}
```
- `(max_iters = ...)` and `until <expr>` are both optional.
- If `return` is omitted, every top-level `let` binding inside the `loop` body is exposed cleanly under the loop namespace (e.g. `rl.grpo_split[MetricRecord]`, `rl.ckpts`).

### Live Incremental Streaming (`follow`)
Marks a `stream` / execution run for incremental `±1` Z-set delta propagation (`stream(live_orders, by = "account", follow = true)` or `tl run --follow`). Statically refuses non-incremental operators (`RIGHT`/`FULL`/`CROSS JOIN`, unpartitioned `WINDOW`, `ORDER BY` + `LIMIT`/`OFFSET`, `MEDIAN`, global `N->1`, and `loop`).

### File-Scoped Runtime Tuning (`tune`) & Import Overrides
Operational hints (`profile`, `memory`, `batch_size`, `concurrency`, `retries`, `timeout`, `disk_cache`, `store`, `cost_per_1k_rows`, `replicas`, `keep_checkpoints`) live flat in `.tlane` using `tune` (zero Python decorators, zero `[op.*]` globals in `tl.toml`, zero extra indentation, and stripped from `op_hash`):

```tlane
tune * { retries = 3, timeout = 5m, disk_cache = "auto" }          // file-wide default for ops/actors in this file

tune embedder, reward_scorer { profile = "gpu", batch_size = 64, concurrency = 2 }
tune reward_scorer           { memory = 24GB, replicas = 2 }
tune transcribe              { profile = "io", concurrency = 32, cost_per_1k_rows = 2.50 }
tune decode_pcm              { store = "auto" }                   // or `audio_clips.pcm` for one specific edge
tune rl                      { keep_checkpoints = 5 }

// Override imported modules/globs cleanly without touching the imported file:
tune bge.embedder            { batch_size = 16 }
tune models.*.embedder       { retries = 5 }
```
- **Precedence (most specific wins, merged per key):** **Built-in default < imported module `tune` (`alias.*` < `alias.op` < `alias.tbl.col`) < current file `tune *` < `tune op_or_loop` < `tune tbl.col` / `tune loop.tbl.col` < caller `tune alias.*` < caller `tune alias.op` < caller `tune alias.tbl.col`** (later `tune` at identical specificity wins).
- **Scoping & validation:** `tune` is top-level only (never inside `fn` or `loop`; destructured `fn` outputs and `loop` fields are targeted by top-level dotted names e.g. `tune audio_clips.pcm` or `tune rl.grpo_split`). `tune *` affects only declarations/calls inside its own `.tlane` file. Conflicting sibling diamond overrides on a shared imported node (and across multiple top-level graphs in one repo) fail `tl check` unless resolved by an outer caller `tune`. Unknown keys, non-constant expressions, invalid ranges (`retries < 1`), mismatched target kinds (`keep_checkpoints` on non-`loop`, `replicas` on non-`actor`, `store = "auto"` on `Sql`/`N->1`), unresolved targets, and `tune` on read-only `@dep` `store = true` tables are static errors.

---

## 8. Static Validation Rules (`tl-lang`)

`tl-lang` validates every rule below over `&dyn Vfs` without executing Python or `rustc`:
1. **No undefined symbols & explicit acyclic refs:** constants & values live in `.tlane`, only `secret("NAME")` comes from `tl secret`; `let tbl: RowType = [...]` annotates row schema cleanly; acyclic cross-table column refs (`docs.text -> vocab`) and `loop until cond` post-refs are allowed.
2. **No path escapes & repo-only `.tlane`/`.py`/`.rs` sources:** every `.tlane` file, every `.py` op/helper file, every Rust op crate, and all of their transitive local imports must resolve to **non-gitignored** files inside the Git repository root (or a pinned `@dep` Git repo commit in `tl.lock`) — reject `/`, `..` root escapes, symlinks escaping root, gitignored `.py`/`.rs` imports, external host `.py`/`.tlane` imports (`sys.path`, `importlib`, `pyproject.toml`/`uv.lock` `file://` or `path = "../..."`), Rust crate escapes (`#[path]`, `include!`, `include_str!`, `include_bytes!`, `Cargo.toml` `path = "../..."`), and non-Git URL entries in `tl.toml` `[deps]` (local `path` belongs only in gitignored `tl.local.toml` `[deps.override]`).
3. **One definition per table:** parsing covers all `.tlane` files in the repo at once (yielding `1` or `N` connected or independent graphs); reject duplicate `let`/symbol names within a `.tlane` file and external column appends (zero repo-wide global variable namespace or cross-file variable collisions).
4. **Strict generated-type enforcement & shallow ops:** generated Python/Rust files must match `.tlane` `type` declarations (`tl check --codegen`), and every Python/Rust op must use concrete typed parameters/returns (**zero `dict`, zero `dict[...]`, zero `Any`, zero `total=False`, zero nested `list[list[...]]`, zero `T??`, zero recursive/wildcard types, and zero union inputs on `1->1` ops**).
5. **SQL syntax & hygiene (`sqlparser`):** reject DDL/DML (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`), `UNION`/`UNION ALL`, `UNNEST`/`LATERAL`, and `RECURSIVE` CTEs inside `.tlane` views; complex SQL expression return types are verified through `lang::SqlLogicalValidator`, bound once to the schema-only `sql::Logical::validate_view` by project assembly.
6. **Ephemeral (`temp`) isolation:** any reference to a `temp` binding or column inside `` sql`...` `` is a static error.
7. **Acyclicity:** any column- or table-level cycle outside an explicit `loop` block (or recursive `fn` macro) is a static error.
8. **Single row-domain for multi-input `1->1` ops:** every column argument to a `1->1` op must match (or share a strict mask-ancestor of) the target table's row-domain, or be a singleton scalar / 1-row `N->1` broadcast column (e.g. `vocab.table`).
9. **Union schema compatibility:** all branches in `[...a, ...b]` must unify cleanly (compatible widening or nullable alignment).
10. **Live stream compatibility:** `follow = true` rejects all non-incremental operators statically.
11. **Static `tune` validation:** enforce valid keys, constant valid ranges, matching target kinds, resolved targets, and conflict-free import overrides.

---

## 9. Lowering to Stage 1 `DesiredGraph`

Each loop export binds a row source, even if its schema is empty. Loop identity also includes the projected columns, feedback and every input used by `until`, including `temp` columns. KEEP remaps all these references before recomputing the loop identity. Display names and `tune` settings stay outside the hash.

Historical references retain the selected node and output port through lookup. The result exposes that table as its default output. Two declarations sharing a node must agree on port IDs, field order, types and key flags. They may use different local field names.

| `.tlane` Construct | Lowered `OpKind` | `inputs: BTreeMap<SlotKey, InputRef>` | `outputs: BTreeMap<PortId, Schema>` |
| --- | --- | --- | --- |
| `let t = Type` / `{ fields }` / `[rows]` / `parquet(...)` / `jsonl(...)` | `OpKind::Input` | `{}` | `{ default: table_schema }` |
| `sql\`...\`` / `from sql\`...\`` | `OpKind::Sql` | Alpha-renamed `$in0`, `$in1`, ... (referenced cols only) | `{ default: sql_schema }` |
| `[...a, ...b]` / `from [...a, ...b]` | `OpKind::Union` | Ordered positional `0`, `1`, ... (zero `let` names; `_source` = writer `lineage_hash`) | `{ default: unified_schema }` |
| `col = f(...)` / `(c1, c2) = f(...)` | `OpKind::Compute { Map1To1, Python\|Rust }` | `pos:0`, `kw:k`, nested `kw:cfg.x` | Single port or positional `PortId(0)`, `PortId(1)` (read-projected) |
| `from gen(...)` / `f(stream(...))` / `s[RecordType]` | `OpKind::Compute { Expand1ToN\|Source\|Reduce, Python\|Rust }` | Slot-tagged args + `by`/`count`/`ranks`/`resume` | Single port or `{ RecordType: Schema }` |
| `let x = loop { ... }` | `OpKind::Loop { body, stop_cond, max_iters, bindings }` | Captured external refs | Exported loop tables/ports |
| `[ "deterministic" ] actor a = Cls(...)` | `DesiredGraph.actors[a]` (`ActorSpec`) | Constructor args (uncached unless `deterministic`) | — |
| `fn m(...) { ... }` | Statically inlined before lowering | — | — |

---

## 10. Compact EBNF Grammar

```ebnf
file         = { item } ;
item         = import_stmt | type_decl | op_decl | actor_decl | fn_decl | let_stmt | tune_stmt ;

import_stmt  = "from" ( STRING | "pkg" STRING ) "import" import_list
             | "import" STRING "as" IDENT
             | "import" STRING ;                         (* non-glob `.tlane` module import *)
import_list  = import_item { "," import_item }
             | "(" import_item { "," import_item } [ "," ] ")" ;
import_item  = IDENT [ "as" IDENT ] ;

type_decl    = "type" IDENT "{" field_decl { field_decl } "}"
             | "type" IDENT "=" IDENT "|" IDENT { "|" IDENT } ;
field_decl   = [ "key" ] IDENT ":" type_expr [ "," ] ;

op_decl      = "op" IDENT "=" expr ;
actor_decl   = [ "deterministic" ] "actor" IDENT "=" expr ;
fn_decl      = "fn" IDENT "(" [ IDENT { "," IDENT } [ "," ] ] ")" "{"
                 { let_stmt | op_decl | actor_decl }
                 "return" expr
               "}" ;

let_stmt     = [ "temp" ] "let" pattern "=" expr ;
pattern      = IDENT [ ":" type_expr ]
             | "(" pattern "," pattern { "," pattern } [ "," ] ")" ;

table_block  = IDENT "{" col_def { col_def } "}"
             | "{" ( from_clause | field_decl { field_decl } ) { col_def } "}" ;
from_clause  = "from" [ from_opts ] expr ;             (* disambiguated from list `[` by `(IDENT|"key") "="` *)
from_opts    = "[" opt_arg { "," opt_arg } [ "," ] "]" ;
opt_arg      = ( IDENT | "key" ) "=" expr ;
col_def      = [ "temp" ] pattern "=" expr ;

expr         = sql_lit | loop_expr | stream_expr | secret_expr | table_block
             | binary_expr ;
binary_expr  = unary_expr { bin_op unary_expr } ;
bin_op       = "+" | "-" | "*" | "/" | "==" | "!=" | "<" | "<=" | ">" | ">=" | "&&" | "||" ;
unary_expr   = [ "!" | "-" ] call_or_index ;

loop_expr    = "loop" [ "(" opt_arg { "," opt_arg } [ "," ] ")" ] [ "until" binary_expr ] "{" { let_stmt | op_decl | actor_decl } [ "return" expr ] "}" ;
stream_expr  = "stream" "(" expr [ "," arg_list ] ")" ;
secret_expr  = "secret" "(" STRING ")" ;
call_or_index = primary { "(" [ arg_list ] ")" | "[" expr "]" | "." ( IDENT | "*" ) | "@" ( IDENT | STRING ) } ;
primary      = "(" expr ")" | list_lit | tuple_expr | record_lit | IDENT | literal ;
arg_list     = arg { "," arg } [ "," ] ;
arg          = [ ( IDENT | "key" ) "=" ] expr ;

list_lit     = "[" [ list_elem { "," list_elem } [ "," ] ] "]" ;
list_elem    = "..." expr | expr ;
(* table_block vs record_lit: disambiguated via lookahead on `IDENT "{"`, `"{ from"`, `"{ key"`, or `"{ IDENT : known_type"` (excluding bare `record_lit` `{ k: v }`) *)
record_lit   = "{" [ IDENT ":" expr { "," IDENT ":" expr } [ "," ] ] "}" ;
tuple_expr   = "(" expr "," [ expr { "," expr } [ "," ] ] ")" ;
type_expr    = IDENT [ "[" type_arg { "," type_arg } "]" ] [ "?" ] ;
type_arg     = type_expr | INT ;
literal      = INT | FLOAT | DURATION | SIZE | BOOL | "none" | STRING ;
BOOL         = "true" | "false" ;
sql_lit      = "sql`" { SQL_TEXT | "${" ( literal | IDENT { "." IDENT } ) "}" } "`" ;

tune_stmt    = "tune" ( "*" | tune_target { "," tune_target } ) "{" tune_field { tune_field } "}" ;
tune_target  = IDENT { "." ( IDENT | "*" ) } ;
tune_field   = IDENT "=" expr [ "," ] ;
```

---

## 11. Canonical Formatting (`tl fmt`)
- 2-space indentation; 110-char line width; trailing commas on multi-line lists, args, and records.
- Imports grouped at top of file (local `.tlane` → `@dep` `.tlane` → local `.py`/`.rs` → `@alias` `.py`/`.rs` → `pkg`), followed by `type` declarations, `let`/`op`/`actor`/`fn` bindings in dependency/authoring order, and flat `tune` rules (`tune *` first).
- `from` clause is always the first entry inside a table `{ ... }` block.
- Inline `` sql`...` `` bodies preserve relative indentation without altering SQL text (SQL identity uses canonical AST, not raw whitespace).
