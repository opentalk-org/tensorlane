# Tensorlane language reference

Start with [Learning Tensorlane](lang.md). Use the [grammar](grammar.ebnf) for syntax and these [checked fragments](../crates/tl/tests/guide.rs) for binding, grouping and output rules.

## Compilation

Validate every visible module against one frozen repository and its dependency locks. Resolve annotations from source without executing user code. Each historical reference uses the schema of its own revision. Select run targets only after validation.

## Types and generated records

```tlane
type Order {
  key id: str
  user_id: str
  amount: float
  note: str?
}
```

For scalar, list, union and tensor declarations see [types and inputs](lang.md#types-records-and-inputs).
Allow one primary key per record. Regenerate Python and Rust types with `tl check --codegen` after schema changes. Use base64 literals for bytes and blobs. Treat a timestamp without an offset as UTC. Shaped tensors fix both the element type and the size of every axis.

Nullability applies separately to the list, each element and each field.

```tlane
type Entry { value: int? }
type Packet { entries: list[Entry?]? }
let packets: Packet = [{entries: none}, {entries: []}, {entries: [none]}, {entries: [{value: none}]}]
```

## Imports

```tlane
import "types.tlane"
import "models/bge.tlane" as bge
import "models/*.tlane" as models
import "@audio_prep/pipeline.tlane" as prep
from "ops/review.py" import reconcile
from "ops/dsp/src/lib.rs" import inventory as index_words
from pkg "my_audio_lib.ops" import extract_f0
```

An unaliased import exposes only the module’s own declarations. Globs need an alias. Resolve packages, annotation imports and file paths relative to their declaring snapshot, even when the caller uses another version.

```tlane
let lr: float = 3e-4
let token = secret("HF_TOKEN")
let prompts: PromptRow = jsonl("data/prompts.jsonl")
let audio: RawAudio = parquet("data/audio.parquet")
op trainer = TrainOp(lr = lr)
actor reward_scorer = RewardScorer(length_weight = 0.35, keyword_weight = 0.65)
```

Use a configured operation for independent calls. Choose an actor when state and call order affect the result. See [secrets](cli.md#administration) and [input versions](execution.md#read-a-repository-file).

## Tables and computed columns

```tlane
external orders: Order
external payments: { uid: str, amount: float }
external corrections: { key id: str, amount: float }
let limits = [10, 20]
let rates = [{ region: "eu", rate: 1.2 }]
let priced = orders extend {
  fee = calculate(orders.amount)
  total = add(priced.amount, priced.fee)
}
```

Edit the external source. Derived columns keep the parent identity. Qualify new fields through the derived binding and keep dependencies acyclic. Bindings and `extend` columns default to `auto` persistence; prefix `let` (including destructuring) or an `extend` column with `temp`, `store` or `disk` to set the author default (`store` and `disk` are contextual keywords and remain usable as variable or column names). See [persistence tiers](lang.md#persistence-temp-auto-store-and-disk).

```tlane
let raw = [{ id: 1, text: "hello", debug: 0 }]
let public = raw pick { id, text }
let compact = raw omit { debug }
let report = raw pick { text, id } extend {
  size = count_words(report.text)
} omit { text }
```

`pick` sets field order and may rename columns with `old as new`. `omit` preserves the remaining order and does not rename. Source names must be distinct within each projection; output names must be distinct within each `pick` (swaps such as `a as b, b as a` are valid, while self-renames such as `a as a` are rejected). Both require existing names and a nonempty result. Neither changes row identity or multiplicity.

### Spreads

```tlane
let train = [{ id: 1, text: "one", aug: true }]
let test = [{ text: "two", id: 2, extra: 7 }]
let shared = [...train, ...test] pick { id, text }
let separate = [...train omit { aug }, ...test pick { id, text }]
let combined = [...train, ...test] pick { id, text, aug? }
```

Apply each writer’s projection before the shared selection. Match fields by name. A shared `pick` permits `aug?` (or `aug? as flag`) if at least one writer supplies it. Other writers contribute nulls. Repeated inputs contribute distinct occurrences in writer order. A source key becomes an ordinary field.

```tlane
type Train { id: int, text: str, aug: bool? }
let train: Train = [{ id: 1, text: "one", aug: true }]
let test = [{ id: 2, text: "two" }]
let rows = [...train, ...test]
```

### Historical SQL

```tlane
let previous = orders@"review/v1"
let changed = sql`
  SELECT newer.id, newer.amount
  FROM ${orders} newer JOIN ${previous} older ON newer.id = older.id
  WHERE newer.amount <> older.amount
`
```

Use durable relations in SQL; `auto` inputs referenced by SQL promote to `store`, while `temp` inputs are rejected. Join by stable key when positions can change. Temporary results may feed operations directly.

## Pick the scope

Each driving domain contributes rows. Shared constants, broadcasts and samples add dependencies without adding rows. Each argument has its own cursor.

Use `f(t)` for each row and `f(t.x, t.y)` for aligned cells. Use `group all` for a whole input and `cogroup all` for independent inputs of different lengths. Global calls run once even on empty input. See [invalidation by scope](storage.md#invocation-scopes).

Place the grouping clause after the last argument and invocation options after a comma. Only ordinary arguments reach the function.

```tlane
let sessions = sessionize(events.time, scale = 2 group by events.user, events.day, @key="session_id")
```

### Grouping and cogrouping

Use `group` for a single domain. A keyed `cogroup` calls the function once per key on either side, with an empty collection for a missing side. Two orders and three payments produce one balance.

```tlane
let balances = reconcile(
  orders.amount,
  payments.amount cogroup by orders.user_id == payments.uid,
)
```

```python
from collections.abc import Iterator

def reconcile(orders: list[float], payments: Iterator[float]) -> float:
    return sum(orders) - sum(payments)
```

Use one compatible non-nullable column per domain in each equality chain. Keyed results begin with the grouping columns.

```tlane
let daily = reconcile_three(
  a.x, b.y, c.z cogroup by a.id == b.uid == c.customer and a.day == b.date == c.day,
)
```

### Windows and ranks

`@batch=N` cuts consecutive rows into logical windows within each group. The final window can be shorter. `@ranks=N` sends position `i` to rank `i % N`. Run empty ranks too. Assign membership before applying delivery order. Ranks have no implicit synchronization or merge.

### Delivery and shared inputs

- `list[T]` waits for closure. `Iterator[T]` can consume a stream. A list stored in a cell remains a single value.
- `broadcast` shares a finite read-only list for a run or iteration. Empty input gives an empty list.
- `latest` pins the last eligible committed occurrence before batching. Wait on an open empty input, fail on a closed empty input and reject temporary fields. Retry with the same sample.
- Share a scalar automatically only with a guaranteed singleton. An external table or SQL `LIMIT 1` can still be empty.

## Choose the output

| Return annotation | Binding | Rows per call |
| --- | --- | --- |
| `T` | `let a = f(t)` | 1 |
| `list[T]` or `Iterator[T]` | `let a = f(t)` | 0 or more |
| `tuple[A, B]` | `let (a, b) = f(t)` | 1 on each port |
| `tuple[list[A], list[B]]` | `let (a, b) = f(t)` | independently sized lists |
| `list[tuple[A, B]]` or `Iterator[tuple[A, B]]` | `let (a, b) = f(t)` | aligned pairs |
| `A \| B` | `let (a: A, b: B) = f(t)` | one on exactly one port |
| `list[A \| B]` or `Iterator[A \| B]` | `let (a: A, b: B) = f(t)` | each record goes to its own port |

A bare list expands into rows. Wrap it in a record to store one value. A tuple of lists allows different port lengths. A sequence of tuples pairs rows by emission.

```tlane
type Embedding { vector: list[float] }
```

```python
from collections.abc import Iterator
from ops._types import Embedding

def tokens(text: str) -> list[str]:
    return text.split()

def stream_tokens(text: str) -> Iterator[str]:
    return iter(text.split())

def embed(text: str) -> Embedding:
    return Embedding(vector=[float(len(text)), float(len(text.split()))])
```

### Result identities

A single result inherits its parent, key, window or rank identity. For multiple results add an emission index per port.

```tlane
let words = split(docs.text, @key="position")
let sessions = sessionize(events group by events.user, @key="session_id")
let edges = build_edges(a, b cogroup by a.id == b.owner, @key=["src", "dst"])
```

`@key` replaces the emission index. Require unique, non-null keys per invocation and port across every frame and retry. Two documents can each emit position zero. The same document cannot emit it twice on one port. Use `int`, `float`, `str`, `bool` or `timestamp` fields.

## Batch independent rows

Use `@batch<=N` when changing width must preserve each logical result. Use `@batch=N` when the window itself defines the result.

```tlane
let words = tokens(docs.text, @batch<=10)
tune tokens {
  batch = 16
  concurrency = 4
  replicas = 8
}
```

```python
def tokens(texts: list[str]) -> list[list[str]]:
    return [text.split() for text in texts]
```

Return one result per input, including empty expansions. Identify the parent of each iterator emission. Use the same delivery convention for all driving inputs.

```tlane
let transcripts = transcribe(audios)
let responses = serve(transcripts group all, @order="ready")
```

Input order is the default. Choose ready order when earlier delivery is worth recording the observed order for replay.

## Graph macros, feedback and tuning

A `fn` expands into ordinary graph bindings. A `loop` reads its previous iteration’s snapshot. Seed each feedback path and specify `until` or a positive `max_iters`. Evaluate the stop condition against the completed iteration. Unpack a loop's explicit `return (…)` by position, as with a `fn` tuple: `let (history, peak) = loop … { … return (history, peak) }`. A loop without `return` cannot be unpacked. `tune` addresses an unpacked loop through any of its bound names.

```tlane
let start = [8]
let ramp = loop(max_iters = 8) until peak.value >= 64 {
  let history = [...start, ...next_size]
  let peak = largest(history group all)
  let next_size = scale(peak.value, factor = 2)
  return history
}
tune ramp { keep_checkpoints = 5 }
```

A [`batch` override](#batch-independent-rows) replaces the window size or physical vector width. `replicas` adds capacity and `concurrency` overlaps calls within one worker. `retries` counts the first attempt. `timeout` applies per attempt. `persist = "temp" | "auto" | "store" | "disk"` overrides inline persistence prefixes and is rejected with `"temp"` wherever durable storage is required (`external`, SQL, `latest`, direct run targets, or optional `?` spread fields). See [history and tuning](lang.md#history-and-tuning) for the other controls.

Resolve hints per key from defaults through imported rules, file-wide `*`, operation and column rules, then caller overrides from broadest to most specific. Later rules of equal specificity win within one file. Sibling conflicts require a common caller override. Reject unresolved targets, invalid ranges, incompatible hints and overrides on read-only dependency outputs.
