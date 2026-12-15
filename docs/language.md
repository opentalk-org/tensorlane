# Tensorlane Language Specification (`.tlane`)

Complete syntax, type system, static rules, and Stage-1 `DesiredGraph` lowering for `.tlane` pipeline files (`tl-lang`).

## 1. Design Principles
- **Pure declarative dataflow topology:** `.tlane` files describe *what should exist* (Stage 1 `DesiredGraph`) — no imperative control flow (`if`, `for`, `while`, closures, mutation, or side effects).
- **Uniform `let` bindings:** root tables, external inputs, variables, secrets, inline tables, derived tables, SQL views, spread unions, streams, and feedback loops all use `let`.
- **One definition per table:** every table is declared once in one `{ ... }` block (`from` inside `{ ... }`). Columns cannot be appended from outside its block.
- **Explicit qualification everywhere:** column references are always `table.col`.
- **Two write-time persistence forms:** stored by default (`=`) and ephemeral (`temp`, never uploaded, statically banned in SQL).
- **SQL is the only relational DSL:** filtering, joins, grouping, windows, and projections use `` sql`...${table}...` ``; no custom query DSL exists.
- **1:1 Git repository boundary:** all import paths are virtual paths anchored at the Git root (zero `../`, zero host filesystem paths). Operational settings live in `tl.toml` (not inside `.tlane`).

---

## 2. Lexical Structure

- **Comments:** `// line comment` and `/* block comment */`. Comments never affect `op_hash`.
- **Identifiers:** `[a-zA-Z_][a-zA-Z0-9_]*`. Leading `_` is reserved for system columns (`_id`, `_pos`, `_job`, `_parent`, `_call`, `_cursor`, `_source`).
- **Keywords:** `from`, `import`, `as`, `pkg`, `type`, `let`, `temp`, `op`, `actor`, `fn`, `return`, `loop`, `stream`, `sql`, `input`, `secret`, `key`, `true`, `false`, `none`.
- **Literals:**
  - `int`: `42`, `1_000_000`, `-7`
  - `float`: `3.14`, `3e-4`, `-1.5e-2`
  - `bool`: `true`, `false`
  - `none`: null/absent value
  - `duration` / `size`: `500ms`, `30s`, `5m`, `2h`, `64KB`, `32MB`, `2GB`
  - `str`: `"utf-8 string"`
  - `sql` template: `` sql`SELECT ... FROM ${table} WHERE x >= ${min_len}` `` (multi-line; `${expr}` interpolates tables or scalar values; `` \` `` escapes a backtick)
  - `list`: `[a, b, c]`
  - `record` literal: `{ id: "p_01", text: "Hello", difficulty: 0.45 }`

---

## 3. Types (`type`) & Schema Inference

### Primitive & Compound Types
| Type | Meaning |
| --- | --- |
| `str`, `int`, `float`, `bool`, `bytes` | Standard scalar types (`int` = i64, `float` = f64) |
| `blob` | `pathlib.Path`-compatible binary/directory handle (`>64 KiB` auto-offloaded to `blobs/`) |
| `json` | Arbitrary JSON value stored as UTF-8 string |
| `tensor` | Multi-dimensional numeric tensor (optional annotation: `tensor[f32, 1024]`) |
| `timestamp` | UTC microsecond timestamp |
| `list[T]`, `dict[K, V]` | Homogeneous list / typed map (`K` must be `str` or `int`) |
| `T?` | Nullable `T` |
| `TypeName` | Named record or union declared via `type` or inferred from Python/Rust |

### `type` Declarations (Records & Tagged Unions)
Records and sum/union types (for multi-type yielding ops) are declared with `type` (and can generate Python dataclasses or Rust structs via `tl codegen`), OR inferred directly from imported Python (`@dataclass`, `TypedDict` — rejecting untyped `dict`/`Any` and `total=False`) and Rust (`#[derive(Record)]` concrete nominal structs via `syn`):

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

// Local Rust ops/types (virtual path anchored at Git repo root; packs full owning crate into tree_blob)
from "ops/dsp/src/lib.rs" import (
  resample,
  vad_segment,
)

// Locked external Git dependency alias (declared in tl.toml [deps], pinned in lockfile)
from "@utils/nlp.py" import clean_text

// Locked third-party package (pinned in uv.lock / Cargo.lock)
from pkg "my_audio_lib.ops" import extract_f0

// Sub-pipeline .tlane modules (direct, aliased, or glob)
import "types.tlane"
import "models/bge.tlane" as bge
import "models/*.tlane" as models
```

Rules:
- Paths starting with `/` or containing `..` are static errors.
- `import "types.tlane"` brings exported symbols into scope; `import "models/*.tlane" as models` namespaces them (`models.*.metrics`).

---

## 5. `let` Bindings: Variables, Secrets, External Inputs, Constants & Ops

Everything is bound with `let` (plus `op` and `actor` for configured callables/services):

```tlane
// Variables & secrets (overridden/bound via tl.toml [vars] or CLI --var; secret value never enters op_hash)
let lr: float  = 3e-4                            // default value, overridable via [vars] / --var
let model_name: str                              // required typed variable (must be bound in [vars] / --var)
let hf_token   = secret("HF_TOKEN")

// Pure compile-time constant
let prompt_prefix = "Summarize: "

// External / cross-store read-only input table (bound in tl.toml [inputs])
let raw_audio = input(RawAudio)                  // using a `type`
let prompts   = input {                          // or inline schema
  key id: str
  text:   str
}

// Configured op (constructor args bound separately from per-row args)
op embedder = EmbedModel(model = model_name, normalize = true)
op trainer  = TrainOp(lr = lr)

// First-class long-lived stateful RPC actor (separate from table OpNodes)
actor reward_actor = RewardScorer(length_weight = 0.35, keyword_weight = 0.65)
```

---

## 6. Table Definitions (All 5 Uniform Forms via `let`)

All tables are `let` bindings. Default `=` is **stored**; `temp` marks **ephemeral** (streamed only, never uploaded, statically banned in SQL).

### Form 1 — Editable Root Table (Supports `append`, `upsert`, `delete`)
Bound to a `type`, an inline schema block, or a `type` with attached computed columns:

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

### Form 2 — Inline Literal Rows
```tlane
let rl_prompts = [
  { id: "p_01", prompt: "Explain caching", difficulty: 0.45 },
  { id: "p_02", prompt: "Explain Arrow",   difficulty: 0.65 },
]
```

### Form 3 — Derived / Compute Table (`from` inside `{ ... }`, `1->1`, `temp`, `1->N`, `Source`, `N->1`/`N->M`, Multi-Type Split)
```tlane
// Derived table with `from` inside `{ ... }`, ephemeral `temp` column, destructuring, typed col, kwargs
let clips = {
  from vad_segment(raw_audio.path, raw_audio.speaker, min_duration_s = 0.4)

  temp pcm               = decode_pcm(clips.audio)         // streamed only, never uploaded, banned in SQL
  snr_db                 = compute_snr(clips.pcm)
  (transcript, cer)      = transcribe(clips.pcm, clips.speaker, token = hf_token)
  embedding: list[float] = embedder(clips.pcm)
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

let batches = pack_batch(stream(clips.embedding, count = 1024, ranks = 4))

// Multi-type yield routing (`op[RecordType]`): runs once, routes typed records to separate tables
let sft_split  = train_sft(stream(batches), lr = lr, steps = 12)
let sft_metrics = sft_split[MetricRecord]
let base_ckpts  = sft_split[CheckpointRecord]
```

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
Encapsulates the feedback cycle inside one `OpKind::Loop { body, stop_cond, max_iters }` node so the outer `DesiredGraph` stays a strict DAG (`max_iters` and `keep_checkpoints` live in `tl.toml` `[loop.<name>]`):

```tlane
let rl = loop {
  let rollouts = {
    from generate_rollouts(stream(rl_prompts), ckpts = stream(ckpts), group_size = 4)
    reward = reward_actor(rollouts.prompt, rollouts.response, rollouts.expected_keywords)
  }
  let rl_batches = collate_rl(stream(rollouts), batch_size = 4)
  let grpo_split = grpo_step(stream(rl_batches), ckpts = stream(ckpts), lr = 0.12)
  let ckpts = {
    from [...base_ckpts, ...grpo_split[CheckpointRecord]]
  }
}
```

### Live Incremental Streaming (`follow`)
Marks a `stream` / execution run for incremental `±1` Z-set delta propagation (`stream(live_orders, by = "account", follow = true)` or `tl run --follow`). Statically refuses non-incremental operators (`RIGHT`/`FULL`/`CROSS JOIN`, unpartitioned `WINDOW`, `ORDER BY` + `LIMIT`/`OFFSET`, `MEDIAN`, global `N->1`, and `loop`).

---

## 8. Static Validation Rules (`tl-lang`)

`tl-lang` validates every rule below over `&dyn Vfs` without executing Python or `rustc`:
1. **No undefined symbols or unbound required typed `let` / `input(...)`.**
2. **No path escapes:** reject `/` or `..` in all `.tlane` imports and `tl.toml` `[deps]`.
3. **One definition per table:** reject duplicate table names or external column appends.
4. **Strict record & call typing:** validate argument names, positions, and types against `.tlane` `type`s, Python dataclasses/`TypedDict`s, and Rust nominal structs (`syn`); reject untyped `dict`/`Any`, `total=False`, and macro-generated Rust op signatures.
5. **SQL syntax & hygiene (`sqlparser`):** reject DDL/DML (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`), `UNION`/`UNION ALL`, `UNNEST`/`LATERAL`, and `RECURSIVE` CTEs inside `.tlane` views; complex SQL expression return types are verified via zero-I/O `sql::validate_logical_plan`.
6. **Ephemeral (`temp`) isolation:** any reference to a `temp` binding or column inside `` sql`...` `` is a static error.
7. **Acyclicity:** any column- or table-level cycle outside an explicit `loop` block (or recursive `fn` macro) is a static error.
8. **Single row-domain for multi-input `1->1` ops:** every column argument to a `1->1` op must match (or share a strict mask-ancestor of) the target table's row-domain.
9. **Union schema compatibility:** all branches in `[...a, ...b]` must unify cleanly (compatible widening or nullable alignment).
10. **Live stream compatibility:** `follow = true` rejects all non-incremental operators statically.

---

## 9. Lowering to Stage 1 `DesiredGraph`

Every `.tlane` construct lowers directly into uniform `OpNode`s (plus separate `ActorSpec`s):

| `.tlane` Construct | Lowered `OpKind` | `inputs: BTreeMap<SlotKey, InputRef>` | `outputs: BTreeMap<PortId, Schema>` |
| --- | --- | --- | --- |
| `let t = Type` / `input(...)` / `{ fields }` / `[rows]` | `OpKind::Input` | `{}` | `{ default: table_schema }` |
| `sql\`...\`` / `from sql\`...\`` | `OpKind::Sql` | Alpha-renamed `$in0`, `$in1`, ... (referenced cols only) | `{ default: sql_schema }` |
| `[...a, ...b]` / `from [...a, ...b]` | `OpKind::Union` | Ordered `(0, "a")`, `(1, "b")`, ... | `{ default: unified_schema }` |
| `col = f(...)` / `(c1, c2) = f(...)` | `OpKind::Compute { Map1To1, Python\|Rust }` | `pos:0`, `kw:k`, nested `kw:cfg.x` | Single port or `{ c1: T1, c2: T2 }` |
| `from gen(...)` / `f(stream(...))` / `s[RecordType]` | `OpKind::Compute { Expand1ToN\|Source\|Reduce, Python\|Rust }` | Slot-tagged args + `by`/`count`/`ranks`/`resume` | Single port or `{ RecordType: Schema }` |
| `let x = loop { ... }` | `OpKind::Loop { body, stop_cond, max_iters }` | Captured external refs | Exported loop tables/ports |
| `actor a = Cls(...)` | `DesiredGraph.actors[a]` (`ActorSpec`) | Constructor args (not a table `OpNode`) | — |
| `fn m(...) { ... }` | Statically inlined before lowering | — | — |

---

## 10. Compact EBNF Grammar

```ebnf
file         = { item } ;
item         = import_stmt | type_decl | op_decl | actor_decl | fn_decl | let_stmt ;

import_stmt  = "from" ( STRING | "pkg" STRING ) "import" import_list
             | "import" STRING [ "as" IDENT ] ;
import_list  = import_item { "," import_item }
             | "(" import_item { "," import_item } [ "," ] ")" ;
import_item  = IDENT [ "as" IDENT ] ;

type_decl    = "type" IDENT "{" { field_decl } "}"
             | "type" IDENT "=" IDENT { "|" IDENT } ;
field_decl   = [ "key" ] IDENT ":" type_expr [ "," ] ;

op_decl      = "op" IDENT "=" expr ;
actor_decl   = "actor" IDENT "=" expr ;
fn_decl      = "fn" IDENT "(" [ IDENT { "," IDENT } [ "," ] ] ")" "{"
                 { let_stmt | op_decl | actor_decl }
                 [ "return" expr ]
               "}" ;

let_stmt     = [ "temp" ] "let" pattern [ "=" expr ] ;
pattern      = IDENT [ ":" type_expr ]
             | "(" pattern { "," pattern } [ "," ] ")" ;

table_block  = [ IDENT ] "{" { table_entry } "}" ;
table_entry  = from_clause | field_decl | col_def ;
from_clause  = "from" [ "[" arg_list "]" ] expr ;
col_def      = [ "temp" ] pattern "=" expr ;

expr         = sql_lit | loop_expr | stream_expr | table_block
             | call_or_index | path_expr | list_lit | record_lit
             | tuple_expr | literal | binary_expr | unary_expr ;

loop_expr    = "loop" "{" { let_stmt | op_decl | actor_decl } [ "return" expr ] "}" ;
stream_expr  = "stream" "(" expr [ "," arg_list ] [ "," ] ")" ;
call_or_index = primary { "(" [ arg_list ] ")" | "[" expr "]" | "." IDENT | "@" IDENT } ;
arg_list     = arg { "," arg } [ "," ] ;
arg          = [ IDENT "=" ] expr ;

list_lit     = "[" [ list_elem { "," list_elem } [ "," ] ] "]" ;
list_elem    = "..." expr | expr ;
record_lit   = "{" [ ( IDENT | STRING ) ":" expr { "," ( IDENT | STRING ) ":" expr } [ "," ] ] "}" ;
tuple_expr   = "(" expr "," [ expr { "," expr } [ "," ] ] ")" ;
type_expr    = IDENT [ "[" type_expr { "," type_expr } "]" ] [ "?" ] ;
literal      = INT | FLOAT | DURATION | SIZE | BOOL | "none" | STRING ;
```

---

## 11. Canonical Formatting (`tl fmt`)
- 2-space indentation; 110-char line width; trailing commas on multi-line lists, args, and records.
- Imports grouped at top of file (local `.tlane` → local `.py`/`.rs` → `@alias` → `pkg`), followed by `type` declarations, `op`/`actor`/`fn`, and `let` pipeline bindings.
- `from` clause is always the first entry inside a table `{ ... }` block.
- Inline `` sql`...` `` bodies preserve relative indentation without altering SQL text (SQL identity uses canonical AST, not raw whitespace).
