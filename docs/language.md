# Learning Tensorlane

Tensorlane is a declarative language for data and compute pipelines. Instead of writing scripts that loop over rows, manage intermediate files, and decide what to recompute, you write `.tlane` files declaring *what* tables exist and *how* each derives from others. Ordinary typed Python (or Rust) functions perform the actual work.

Every binding is immutable, and dependencies are tracked per column and value. Because the full graph is known up front, Tensorlane parallelizes independent work, streams values between stages, and skips recomputing anything whose inputs and code have not changed. Editing an unused column leaves downstream results cached.

Pipeline code has no `if` statements, `for` loops, or mutable variables:
- Filter, join, and aggregate rows with SQL.
- Reuse subgraphs with `fn` macros.
- Express iterative feedback explicitly with `loop`.

For the formal syntax, see [grammar.ebnf](grammar.ebnf).

## Tables, rows, columns, and `let`

Everything in Tensorlane is a **table**: an ordered sequence of **rows**, each with the same named, typed **columns**. `let` binds a name to a table once per file and cannot be reassigned.

```tlane
let tax_rate = 0.25
let sample = { id: "a1", amount: 50.0 }
let prices = [10.0, 25.0, 40.0]
let orders = [
  { id: "o1", user: "ada", amount: 40.0 },
  { id: "o2", user: "ada", amount: 50.0 },
  { id: "o3", user: "ben", amount: 80.0 },
]
```

Each literal shape produces a table:
- **Scalar** (`tax_rate`): one row with a single column named `value` (`0.25`).
- **List of scalars** (`prices`): three rows in column `value` (`10.0`, `25.0`, `40.0`).
- **Record** (`sample`): one row with columns `id` and `amount`.
- **List of records** (`orders`): three rows with columns `id`, `user`, and `amount`.

Dot notation selects a single column: `orders.amount` is `[40.0, 50.0, 80.0]`, and `prices.value` is `[10.0, 25.0, 40.0]`.

A few lexical basics:
- **Names**: case-sensitive ASCII letters, digits, and `_`, starting with a letter. Leading underscores belong to system columns (such as `_id` and `_pos`). Keywords such as `key`, `type`, `fn`, `loop`, `latest`, `broadcast`, `secret`, `stream`, `dict`, and the primitive type names are reserved and cannot be used as binding names. Contextual keywords (`store`, `disk`, `pick`, `omit`, `group`, `cogroup`, `all`, `by`, and `and`) can still be used as names.
- **Comments**: `//` to end of line, or `/* ... */` blocks.
- **Scalar literals**: `true`, `false`, `none`, double-quoted strings (with JSON escapes), numbers (`1_000`, `-3`, `3e-4`), durations converted to seconds (`500ms`, `30s`, `5m`, `2h`), and binary sizes (`64KB`, `16MB`, `2GB`, multiplying by 1,024 per step). Write `bytes` and `blob` values as base64 strings. A timestamp string without an offset is UTC.
- **Constant expressions**: arithmetic (`+`, `-`, `*`, `/`), unary `-` and `!`, comparisons (`==`, `!=`, `<`, `<=`, `>`, `>=`), logic (`&&`, `||`), and parentheses, with standard precedence (`||` lowest, unary highest). `/` always yields a `float` (`10 / 4` is `2.5`).

## Types, records, and inputs

Real pipelines read files or editable tables and share structured schemas with Python. Declare a named record with `type`:

```tlane
type Order {
  key id: str
  user: str
  amount: float
  note: str?
}

external live_orders: Order
external adjustments: { key id: str, delta: float }
let archived: Order = jsonl("data/orders.jsonl")
let history: Order = parquet("data/orders.parquet")
let empty_notes: str = []
let api_key = secret("BILLING_API_KEY")
```

### Primitive and structured types

- **Basic primitives**: `int` (64-bit signed), `float` (64-bit), `bool`, `str`, and `bytes`.
- **`timestamp`**: UTC microseconds (Python `datetime`).
- **`blob`**: a file or directory handle (Python `Path` or `tensorlane.Blob`).
- **`tensor`**: a dense array (Python `tensorlane.Tensor`, `torch.Tensor`, or `tensorflow.Tensor`), optionally shaped with dtype and positive dimensions such as `tensor[f32, 2, 2]` (Python `Tensor[f32, 2, 2]`). A bare `tensorlane.Tensor` parameter defaults to dtype `f64` with any shape, so it accepts `tensor[f64, 2]` but not an unshaped `tensor`. Supported dtypes are `bool`, `f16`, `f32`, `f64`, and signed or unsigned integers of width 8, 16, 32, or 64 (`i8`..`i64`, `u8`..`u64`).
- **Nullable fields (`?`)**: adds one nullable layer. `note: str?` accepts a string or `none` (Python `str | None` or `Optional[str]`), and inline records may omit nullable fields (defaulting to `none`).
- **Primary keys (`key`)**: at most one field per record may carry `key`.
- **Stored lists (`list[T]`)**: stores a list of primitives or flat records in one cell, with independent nullability (`list[int?]?`). Storage stays shallow: nested stored lists (`list[list[int]]`), recursive records, `dict`, and `Any` are rejected.
- **Generated record types**: from `.tlane` `type` declarations, `tl check --codegen` generates matching Python dataclasses (`from ._types import Order`) and Rust structs. Rerun it after every schema change, since `tl check` rejects stale generated types.

### Inputs and type annotations

- **`external`**: declares an editable table from a named type (`live_orders`) or inline schema (`adjustments`). It starts empty and accepts appends, keyed upserts, and key deletions from outside the pipeline through the [SDK](cli.md#sdk) (`tl.open("main.tlane:live_orders").append(rows)`). Run `tl check --update-lock` once after declaring it so `tl.lock` records its root ID.
- **`jsonl` and `parquet`**: read external files using the declared `: Type` schema. Each line of `data/orders.jsonl` is a JSON object such as `{"id": "o1", "user": "ada", "amount": 40.0}`, with omitted nullable fields (`note`) reading as `none`. Relative paths resolve inside the project root and pin with its snapshot. For local `file://` inputs set `TL_INPUT_ROOT`; for public HTTPS, S3, or Hugging Face URLs set `TL_INPUT_ORIGINS`.
- **Working with `blob` files in Python**: use `path.stat().st_size` for size and `path.open("rb")` to read slices without downloading the whole file; request a full local path only when you need all bytes. Return files created in your working or temporary directory (symlinks and special files in returned directories are rejected).
- **`: Type` annotations**: check matching fields in declared order on any `let` binding (literals, aliases, calls, or SQL) and are required on empty lists (`empty_notes` gets one column `value: str`).
- **`secret`**: names a runtime credential stored with `tl secret set BILLING_API_KEY`, supplied at execution time, and excluded from source and cache keys. It is not a table, so it cannot be aliased, queried, or spread. Pass it directly to a `str` parameter or constructor argument (`op client = Client(token = api_key)`).

## Calling functions

Import typed Python functions and call them on table columns:

```python
# ops/billing.py
def with_fee(amount: float, rate: float) -> float:
    return amount * (1.0 + rate)

def add(a: float, b: float) -> float:
    return a + b

def default_rate() -> float:
    return 0.25
```

```python
# ops/orders.py
from ._types import Order

def describe(order: Order) -> str:
    return f"{order.id}:{order.user}"
```

```tlane
from "ops/billing.py" import with_fee, add, default_rate
from "ops/orders.py" import describe

type Order { key id: str, user: str, amount: float }

let orders: Order = [
  { id: "o1", user: "ada", amount: 40.0 },
  { id: "o2", user: "ada", amount: 50.0 },
  { id: "o3", user: "ben", amount: 80.0 },
]
let base_rate = default_rate()
let totals = with_fee(orders.amount, rate = 0.25)
let doubled = add(orders.amount, totals.value)
let labels = describe(orders)
```

How calls run:
- **Row-wise by default**: `with_fee` runs three times with `40.0`, `50.0`, and `80.0` (each receiving constant `rate = 0.25`), producing `totals.value = [50.0, 62.5, 100.0]`.
- **Aligned columns**: `add` pairs each `orders.amount` with its matching `totals.value`, producing `[90.0, 112.5, 180.0]`.
- **Zero-driver calls**: `default_rate()` takes no table inputs, so it runs **once** and produces `[0.25]`. A zero-driver function returning `list[T]` or `Iterator[T]` acts as a row source generating zero or many rows from scratch.
- **Single-column shorthand**: for a table with only a `value` column, `add(orders.amount, totals)` is shorthand for `add(orders.amount, totals.value)`.
- **Record projection**: for a generated record parameter (`Order`), passing `orders` directly (`describe(orders)`) projects its fields, producing `["o1:ada", "o2:ada", "o3:ben"]`.

A few rules for imports and signatures:
- Use `=` for bindings and keyword arguments, and `==` for equality.
- Python functions must annotate every parameter and return type (`*args` and `**kwargs` are rejected). 
- Python functions may be `def` or `async def`.
- Imports support `as` aliases and multi-line parentheses (`from "ops/billing.py" import (with_fee as fee, add,)`), Rust functions (`from "ops/dsp.rs" import scale as scale_rs`), and pinned Python packages (`from pkg "audio_lib.ops" import extract_f0`).

### Input alignment

`add(orders.amount, totals.value)` works because `totals` came one-to-one from `orders`, so both share one **row domain** (row 0 aligns with row 0, and so on). Independent tables never share a row domain, even with equal lengths or identical values. `same` pairs `left` with itself (`[20.0, 40.0]`), but `left` and `right` cannot be paired:

```tlane
from "ops/billing.py" import add

let left = [10.0, 20.0]
let right = [1.0, 2.0]
let same = add(left.value, left.value)
// Compile error: add: unrelated row domains
// let wrong = add(left.value, right.value)
```

Tensorlane never silently zips unrelated tables. Combine independent tables explicitly with `cogroup` or SQL, covered below.

## Persistence: `temp`, `auto`, `store`, and `disk`

Every binding sits on a 4-tier persistence ladder from weakest to strongest: `temp < auto < store < disk`, with `auto` as the default. Prefix a `let` binding (including destructuring `let (a, b) = ...`) to set its author default (reusing `ops/billing.py` above):

```tlane
from "ops/billing.py" import with_fee, add

let orders = [{ id: "o1", amount: 40.0 }, { id: "o2", amount: 80.0 }]
temp let with_tax = with_fee(orders.amount, rate = 0.25)
let adjusted = add(orders.amount, with_tax.value)
store let ledger = add(adjusted.value, orders.amount)
disk let hot_totals = with_fee(ledger.value, rate = 0.05)
```

- **`temp`**: stream and RAM only. Never written to durable storage and disables the worker local disk cache. Rejected by SQL queries, `latest`, direct run targets, `external` tables, and optional `?` spread fields.
- **`auto` (default, plain `let`)**: smart default that saves outputs durably when reusing them is cheaper than recomputing, and caches hot reads on local disk after repeated access. Automatically promotes to `store` whenever durability is required (direct run targets, SQL inputs, `latest`, `loop` captures, fan-out to 2+ consumers, or non-deterministic actors). Querying an auto-dropped intermediate via SQL reports an error suggesting adding `store` or running it directly.
- **`store`**: always persisted durably (local store or object storage) plus a demand-based worker local disk cache.
- **`disk`**: always persisted durably and pinned in the worker local disk cache from the first read.

`store` and `disk` are contextual keywords, so they remain usable as ordinary variable or column names (such as `let store = ...` below). When shared aliases refer to the same computation, their tiers merge by the strongest requirement (`temp < auto < store < disk`). Top-level `tune` rules (covered at the end) can also override inline prefixes per target with `persist = "temp" | "auto" | "store" | "disk"`.

## Computed columns, `pick`, `omit`, and spreads

To add or reshape columns without creating separate disconnected tables, use `extend`, `pick`, and `omit`. All three are postfix operators that chain left-to-right (reusing `ops/billing.py` above):

```tlane
from "ops/billing.py" import with_fee, add

let raw = [
  { id: "o1", user: "ada", amount: 40.0, debug: "web" },
  { id: "o2", user: "ben", amount: 80.0, debug: "app" },
]
let billed = raw extend {
  temp total = with_fee(billed.amount, rate = 0.25)
  store twice = add(billed.amount, billed.total)
}
let report = raw omit { debug } extend {
  total = with_fee(report.amount, rate = 0.25)
} pick { id, total }
```

- **`extend { ... }`**: attaches new columns to any table expression (a reference, literal, call, SQL query, spread, historical table, or `fn`/`loop` output). Inside the block, read inherited and computed columns through the new binding (`billed.amount`, `billed.total`). Acyclic forward references are allowed, and each expression must produce one value per base row. Computed columns accept the same `temp`, `store`, and `disk` prefixes as `let` (defaulting to `auto`), while contextual names like `store = ...` still work as column names. Here `billed` adds `total` (`50.0`, `100.0`) and `twice` (`90.0`, `180.0`).
- **`omit { ... }`**: hides listed columns while keeping the rest in order. Omitting a name frees it for a later `extend`, while `raw.debug` remains readable on `raw`.
- **`pick { ... }`**: keeps only the listed columns in the given order, and can rename them with `as` (`pick { id as order_id, total }`). Swaps such as `pick { a as b, b as a }` are allowed, while self-renames (`a as a`), duplicate source names, and duplicate output names are rejected. Here `report` exposes `("o1", 50.0)` and `("o2", 100.0)`.
- **Zero compute cost**: `pick` and `omit` add no execution stage - both preserve row identities, order, row domain, and column-level caching (even when `pick` reorders or renames columns). At least one column must survive at every step.

### Combining tables with spreads

To stack rows from multiple tables into one table, spread them inside `[...]`:

```tlane
let online = [{ id: "o1", amount: 40, promo: true }]
let store = [{ amount: 25.5, id: "s1", register: 3 }]

let all_sales = [...online, ...store] pick { id, amount }
let with_promo = [...online, ...store] pick { id, amount, promo? }
```

- **Row order and repetition**: rows appear in spread order (`online`, then `store`). Repeating a table (`[...online, ...online]`) keeps every copy with its own row identity. Because spreads can repeat rows, any `key` column from an editable table becomes an ordinary column in the merged output.
- **By-name matching and widening**: columns align **by name**, never by position. Compatible numeric types widen while preserving nullability (`int` `40` + `float` `25.5` -> `float` `40.0`, `25.5`).
- **Shared vs. per-source projections**: a `pick` or `omit` after `[...]` runs on every source table before merging, so dropped columns (`register`) need not match. You can also project or rename individual sources before merging (`[...online omit { promo }, ...store pick { id, amount }]`).
- **Optional fields (`?`)**: in a shared `pick` directly on a spread, `?` makes a column nullable (`promo: bool?`, read as `with_promo.promo`, or combined with `as` as `promo? as p`) and fills absent sources with `none` - giving `("o1", 40.0, true)` and `("s1", 25.5, none)`. At least one source must supply each marked field, and a source missing all picked fields still contributes its rows. `?` is not allowed on individual sources, bound tables, or `omit`, and temporary (`temp`) columns cannot supply optional fields in a durable spread.
- **Without a shared `pick`**: any column absent from one source must already be declared nullable where it appears.

## Zero or many rows - and lists as values

Returning `list[T]` or `Iterator[T]` from Python expands that outer container into zero, one, or many rows:

```python
# ops/text.py
from collections.abc import Iterator
from ._types import Embedding

def words(text: str) -> list[str]:
    return text.split()

def stream_words(text: str) -> Iterator[str]:
    yield from text.split()

def embed(text: str) -> Embedding:
    return Embedding(vector=[float(len(text)), float(len(text.split()))])

def vector_sum(values: list[float]) -> float:
    return sum(values)
```

```tlane
from "ops/text.py" import words, stream_words, embed, vector_sum

type Embedding { vector: list[float] }

let docs = ["hi there", "", "ok"]
let tokens = words(docs.value)
let streamed = stream_words(docs.value)
let embeddings = embed(docs.value)
let norms = vector_sum(embeddings.vector)
```

- **Expanding `list[T]`**: `tokens` has **3 rows** (`"hi"`, `"there"`, `"ok"`). The empty string `""` returns `[]` and emits zero rows.
- **Expanding `Iterator[T]`**: `streamed` produces the same 3 rows and identities, except each yielded word can flow downstream immediately. Functions may `yield` or `return iter(...)`, and `Generator`, `AsyncIterator`, and `AsyncGenerator` (for `async def`) work the same way. A generator's final `return` value emits nothing.
- **Stored list fields**: **only the outermost `list` or `Iterator` on a return type expands into rows.** A `list` inside a record field (`Embedding.vector`) is a stored cell and never expands - `embeddings` has 3 rows storing `[8.0, 2.0]`, `[0.0, 0.0]`, and `[2.0, 1.0]`. Returning `list[list[int]]` or `Iterator[list[int]]` is also valid despite shallow storage because the outer container expands into rows, leaving one flat `list[int]` cell per row.
- **Lists as inputs**: passing `embeddings.vector` to `vector_sum` delivers one `list[float]` cell per row, producing `[10.0, 0.0, 3.0]`.
- **New row domain**: because expansion changes row counts, it creates a new row domain and cannot appear inside `extend`.

## Grouping and cogrouping

So far, every call ran once per row. To pass a whole table, all rows sharing a key, or matching keys from independent tables into Python, add a grouping clause in `.tlane`.

Keep the two responsibilities separate:
- The **`.tlane` call** chooses *which rows belong to one logical call*.
- The **Python signature** chooses *how each input arrives* (`list[T]` materialized or `Iterator[T]` streamed) and *how many rows come back* (`U`, `list[U]`, or `Iterator[U]`).

### `group all` and `group by`

```python
# ops/stats.py
def total(amounts: list[float], scale: float = 1.0) -> float:
    return sum(amounts) * scale

def weighted_total(amounts: list[float], weights: list[float]) -> float:
    return sum(a * w for a, w in zip(amounts, weights))
```

```tlane
from "ops/stats.py" import total, weighted_total

let orders = [
  { user_id: "ada", day: 1, amount: 40.0, weight: 1.0 },
  { user_id: "ben", day: 1, amount: 80.0, weight: 0.5 },
  { user_id: "ada", day: 1, amount: 50.0, weight: 2.0 },
]
let empty_orders: float = []

let grand_total = total(orders.amount group all)
let empty_total = total(empty_orders.value group all)
let by_user = total(orders.amount group by orders.user_id)
let doubled = total(orders.amount, scale = 2.0 group by orders.user_id)
let by_user_day = weighted_total(
  orders.amount,
  orders.weight group by orders.user_id, orders.day,
)
```

- **`group all`**: runs `total` **once** over the whole column with `[40.0, 80.0, 50.0]` -> `[170.0]`. On empty input (`empty_total`), `group all` **still runs once** with `[]` -> `[0.0]`.
- **`group by`**: partitions rows in **first-appearance order**. `by_user` runs `total` **twice**: `total([40.0, 50.0])` for `"ada"` (`90.0`), then `total([80.0])` for `"ben"` (`80.0`), producing columns `(user_id, value)`: `("ada", 90.0)` and `("ben", 80.0)`. Keyword arguments precede `group`, so `doubled` yields `("ada", 180.0)` and `("ben", 160.0)`.
- **Multiple aligned inputs and composite keys**: `by_user_day` passes two aligned columns grouped by `(orders.user_id, orders.day)`. For `("ada", 1)`, `weighted_total` receives `[40.0, 50.0]` and `[1.0, 2.0]` (`140.0`). For `("ben", 1)`, it receives `[80.0]` and `[0.5]` (`40.0`), producing `(user_id, day, value)`.
- **Empty tables**: on an empty table, no keys exist, so `group by` makes **zero calls** and yields an empty table.
- **Argument types and keys**: every driving argument requires `list[T]` or `Iterator[T]` even when keys are unique. Passing a whole record table delivers `list[Order]` / `Iterator[Order]`. Grouping `embeddings.vector` delivers `list[list[float]]` / `Iterator[list[float]]`. Grouping columns prepend automatically to the output and are **not** passed to Python unless also listed as arguments (receiving a collection of that column).

### `cogroup all` and `cogroup by`

`group` works on one row domain. To combine two or more independent tables with different row counts - continuing with `orders` above alongside `payments` and `refunds` - use `cogroup`:

```python
# ops/reconcile.py
from collections.abc import Iterator

def balance(orders: list[float], payments: Iterator[float]) -> float:
    return sum(orders) - sum(payments)

def net_three(orders: list[float], payments: Iterator[float], refunds: list[float]) -> float:
    return sum(orders) - sum(payments) - sum(refunds)
```

```tlane
from "ops/reconcile.py" import balance, net_three

let payments = [
  { uid: "ada", date: 1, amount: 30.0 },
  { uid: "cam", date: 1, amount: 50.0 },
]
let refunds = [{ customer: "ada", day: 1, amount: 10.0 }]

let net_all = balance(orders.amount, payments.amount cogroup all)
let user_balances = balance(
  orders.amount,
  payments.amount cogroup by orders.user_id == payments.uid,
)
let daily = net_three(
  orders.amount,
  payments.amount,
  refunds.amount cogroup by orders.user_id == payments.uid == refunds.customer
    and orders.day == payments.date == refunds.day,
)
```

- **`cogroup all`**: runs **once** with `[40.0, 80.0, 50.0]` and `iter([30.0, 50.0])` -> `[90.0]` (and still runs once if every input is empty).
- **`cogroup by`**: performs a **full outer cogroup**. Keys appear in first-appearance order across the tables (`orders`, then `payments`), running `balance` **three times** - once for every key present on either side:

| user_id | `orders` argument | `payments` argument | `value` |
| --- | --- | --- | ---: |
| `"ada"` | `[40.0, 50.0]` | `iter([30.0])` | `60.0` |
| `"ben"` | `[80.0]` | `iter([])` | `80.0` |
| `"cam"` | `[]` | `iter([50.0])` | `-50.0` |

- **Missing sides and empty tables**: any side lacking a key receives an empty collection (`[]` or `iter([])`). If every input table is empty, `cogroup by` makes **zero calls** and yields an empty table.
- **Independent cursors**: each argument chooses `list` or `Iterator` independently and has its own cursor.
- **Multi-way and composite keys**: in `daily`, `==` chains link three domains and `and` adds a second key component, giving `("ada", 1, 50.0)`, `("ben", 1, 80.0)`, and `("cam", 1, -50.0)`. Every `==` chain must include one column from each participating domain. A single `=` is invalid.
- **Output columns**: keyed outputs start with the grouping columns (in `cogroup by`, named from the **leftmost** column of each `==` chain: `user_id`, `day`), followed by `value` for scalar returns or the record's fields for record returns. Key columns must have matching, non-nullable types (`int`, `float`, `str`, `bool`, or `timestamp`), with no duplicate names or collisions with returned fields. Returning `list[U]` or `Iterator[U]` emits zero or many rows per key, each prefixed with its key.

## Windows, physical batching, and ranks

"Batching" covers three distinct needs. Tell them apart by asking: **does changing the batch size change the answer?**

- **Logical windows (`@batch=N`)**: *yes.* Use when an operation genuinely processes fixed chunks of `N` consecutive rows (like chunked summaries, with a possible short tail). Each window is one logical call taking `list[T]` or `Iterator[T]`, and `N` enters the cache key. Works on one domain alone or combined with `group by` (restarting per key).
- **Physical batching (`@batch<=N`)**: *no.* Vectorizes independent row calls for throughput (such as GPU inference). Still **one logical call per row**, with identical identities, alignment, and cache keys for any `N`. The Python function always receives a list (even for a single-row batch) and can also be enabled via `tune { batch = N }` alone. Cannot combine with `group`, `cogroup`, or `@ranks`.
- **Partitions (`@ranks=N`)**: fans one table across `N` independent parallel shards without a key, assigning row `i` to rank `i % N` and running all `N` ranks including empty ones, with no implicit merge between ranks. Cannot combine with `group`, `cogroup`, or `@batch`.

```python
# ops/batches.py
from collections.abc import Iterator

def double(x: int) -> int:
    return x * 2

def window_sum(xs: list[int]) -> int:
    return sum(xs)

def batch_double(xs: list[int]) -> list[int]:
    return [x * 2 for x in xs]

def batch_words(texts: list[str]) -> list[list[str]]:
    return [t.split() for t in texts]

def batch_indexed(texts: list[str]) -> Iterator[tuple[int, str]]:
    for idx, text in enumerate(texts):
        for word in text.split():
            yield idx, word
```

```tlane
from "ops/batches.py" import double, window_sum, batch_double, batch_words, batch_indexed

let nums = [10, 20, 30, 40, 50]
let docs = ["a b", "", "c"]
let tagged = [
  { tag: "a", n: 10 },
  { tag: "a", n: 20 },
  { tag: "a", n: 30 },
  { tag: "b", n: 40 },
]

let row_doubled = double(nums.value)
let sums = window_sum(nums.value, @batch=2)
let tagged_sums = window_sum(tagged.n group by tagged.tag, @batch=2)
let vec_doubled = batch_double(nums.value, @batch<=3)
let tokens = batch_words(docs.value, @batch<=2)
let streamed = batch_indexed(docs.value, @batch<=2)
let shards = window_sum(nums.value, @ranks=3)
```

What each call produces:
- `sums`: three logical calls (`[10, 20]`, `[30, 40]`, `[50]`) -> `[30, 70, 50]`.
- `tagged_sums`: restarts the 2-row window for each `tag` -> `("a", 30)`, `("a", 30)`, `("b", 40)`.
- `vec_doubled`: same aligned `[20, 40, 60, 80, 100]` as `row_doubled`, sending up to three rows per worker call.
- `tokens` and `streamed`: both emit `["a", "b", "c"]`. Under `@batch<=N`, one-to-one maps take `list[T] -> list[U]`, expanding lists return `list[list[U]]` (`[]` for empty parents), and expanding iterators yield `(idx, word)` with a zero-based batch-local parent index `idx`.
- `shards`: sums positions `{0, 3}`, `{1, 4}`, `{2}` -> `[50, 70, 30]`.

| Call | Logical scope | Python receives |
| --- | --- | --- |
| `double(nums.value)` | One row | `int` |
| `total(orders.amount group all)` | Whole table (once even if empty) | `list[float]` or `Iterator[float]` |
| `total(orders.amount group by orders.user_id)` | One key (0 calls if empty) | `list[float]` or `Iterator[float]` |
| `balance(orders.amount, payments.amount cogroup by orders.user_id == payments.uid)` | One key in either table | `list[float], Iterator[float]` |
| `window_sum(nums.value, @batch=2)` | 2 consecutive rows | `list[int]` or `Iterator[int]` |
| `batch_double(nums.value, @batch<=3)` | One row, vectorized up to 3 | `list[int]` |
| `window_sum(nums.value, @ranks=3)` | Partition `i % 3` (all 3 run) | `list[int]` or `Iterator[int]` |

Options prefixed with `@` (`@batch`, `@ranks`, `@key`, `@order`) follow a comma after any `group` or `cogroup` clause. Each may appear at most once, in any order among `@`-options. Without `@`, those names pass through as ordinary keyword arguments to Python.

## Multiple outputs: tuples and unions

When one computation produces several tables in a single pass, return a tuple or record union. The call runs **once** and routes results to each bound output table. (To `extend` one output of a multi-output call, bind its outputs first and then `extend` the table you want.)

```python
# ops/outputs.py
from ._types import OkOrder, FlaggedOrder, CheckEvent

def min_max(xs: list[float]) -> tuple[float, float]:
    return min(xs), max(xs)

def partition(xs: list[float]) -> tuple[list[float], list[float]]:
    return [x for x in xs if x >= 50.0], [x for x in xs if x < 50.0]

def bounds(x: float) -> tuple[float, float]:
    return x - 1.0, x + 1.0

def sum_pair(pair: tuple[float, float]) -> float:
    return pair[0] + pair[1]

def check_order(amount: float) -> CheckEvent:
    return FlaggedOrder(amount, "over_limit") if amount > 100.0 else OkOrder(amount)

def read_amount(event: CheckEvent) -> float:
    return event.amount
```

```tlane
from "ops/outputs.py" import min_max, partition, bounds, sum_pair, check_order, read_amount

type OkOrder { amount: float }
type FlaggedOrder { amount: float, reason: str }
type CheckEvent = OkOrder | FlaggedOrder

let scores = [20.0, 80.0, 50.0]
let (low, high) = min_max(scores.value group all)
let (passed, failed) = partition(scores.value group all)
let ranged = scores extend { (lo, hi) = bounds(ranged.value) }
let span_sum = sum_pair((low.value, high.value))

let amounts = [40.0, 150.0, 90.0]
let (flagged: FlaggedOrder, ok: OkOrder) = check_order(amounts.value)
let ok_amounts = read_amount(ok)
```

### Tuples

Tuple bindings match by position:
- **`tuple[float, float]`**: emits one aligned row per output (`low = [20.0]`, `high = [80.0]`) and can unpack inside `extend` (`ranged`).
- **`list[tuple[float, float]]` / `Iterator[tuple[float, float]]`**: emits zero or many aligned pairs.
- **`tuple[list[float], list[float]]`**: emits independently sized tables (`passed = [80.0, 50.0]`, `failed = [20.0]`). Only a top-level tuple of lists gives independent lengths. `tuple[list[int], int]` emits one aligned pair whose first table stores a `list[int]` cell.
- **Tuple inputs**: pass aligned columns as `(low.value, high.value)` (`span_sum = [100.0]`).

### Record unions

Union bindings match by record type in any order, naming each variant once:
- **Routing**: `ok` receives `(40.0)` and `(90.0)`, while `flagged` receives `(150.0, "over_limit")`. Inline (`OkOrder | FlaggedOrder`), named (`CheckEvent`), and expanding (`list[CheckEvent]`, `Iterator[CheckEvent]`) unions route each record to its matching output table.
- **Union inputs**: a union parameter accepts any table matching one variant (`ok_amounts = [40.0, 90.0]`). If two variants share identical field layouts, a typed record table selects its variant cleanly, while an untyped inline table is rejected as ambiguous.

## Querying and joining with SQL

Use SQL for row filtering, relational joins, sorting, arithmetic, window functions, and standard aggregates. Splice tables or scalars into `` sql`...` `` with `${...}`:

```tlane
let orders = [
  { id: "o1", user_id: "ada", amount: 40.0 },
  { id: "o2", user_id: "ben", amount: 80.0 },
]
let users = [{ id: "ada", country: "PL" }, { id: "ben", country: "US" }]
let threshold = 50.0

let large_orders = sql`
  SELECT orders.id, orders.amount, users.country
  FROM ${orders} orders
  JOIN ${users} users ON orders.user_id = users.id
  WHERE orders.amount >= ${threshold}
`
let big = sql`SELECT id FROM ${orders} WHERE amount >= ${threshold}`
```

`large_orders` holds `("o2", 80.0, "US")`.

- **Splices**: `${...}` accepts durable tables (`auto` inputs promote to `store`, while `temp` inputs are rejected), scalar bindings, or literals (`true`, `false`, `none`, strings, numbers). A SQL query itself may still be bound with `temp let` to feed a downstream function. Quoted SQL strings and SQL comments are left untouched.
- **Allowed SQL**: a single read-only `SELECT`, including non-recursive `WITH` CTEs, joins, `GROUP BY`/`HAVING`, `WINDOW`, `ORDER BY`, `LIMIT`, subqueries, and `VALUES` inside a CTE or derived table. SQL keeps standard SQL operators (including `=`). One-letter table aliases trigger the `short-sql-alias` warning, so use descriptive aliases instead.
- **Disallowed SQL**: `UNION`/`UNION ALL` (use spreads), `UNNEST`/`LATERAL` (use expanding functions), recursive CTEs (use `loop`), standalone `VALUES`, and write/DDL statements.
- **System columns**: `SELECT *` hides internal metadata columns, while explicit `_id`, `_pos`, `_source`, and other system columns remain selectable when needed.
- **Filtered alignment**: a simple projection or `WHERE` filter over one table (`big`) stays aligned with its source - pairing `big.id` with `orders.amount` in a downstream row call runs only `"o2"` paired with `80.0`, with `big` driving which rows run. Independently filtered queries do not align.

## Shared inputs: singletons, `broadcast`, and `latest`

Sometimes every row or group needs a shared scalar or lookup table alongside its own inputs, without adding driving rows or grouping keys:

```python
# ops/shared.py
def total(xs: list[float]) -> float:
    return sum(xs)

def share(amount: float, whole: float) -> float:
    return amount / whole

def adjusted(amount: float, tiers: list[float], multiplier: float) -> float:
    return amount * multiplier + sum(1.0 for t in tiers if amount >= t)

def group_adjusted(amounts: list[float], tiers: list[float]) -> float:
    return sum(amounts) + float(len(tiers))
```

```tlane
from "ops/shared.py" import total, share, adjusted, group_adjusted

let orders = [{ user: "ada", amount: 20.0 }, { user: "ben", amount: 80.0 }]
let tiers = [10.0, 50.0]
let rates = [1.0, 1.5]

let whole = total(orders.amount group all)
let shares = share(orders.amount, whole.value)
let priced = adjusted(orders.amount, broadcast(tiers.value), latest(rates.value))
let by_user = group_adjusted(orders.amount, broadcast(tiers.value) group by orders.user)
```

Three mechanisms provide shared inputs:
- **Guaranteed singletons (automatic)**: constants and tables statically guaranteed to have **exactly one row** - scalar literals, one-element lists, record literals, zero-driver calls, and single-output `group all` or `cogroup all` calls - share automatically into scalar parameters. Here `whole` (`100.0`) auto-shares into `shares` (`[0.2, 0.8]`). Tables without that guarantee (`external`, `group by`, SQL `LIMIT 1`) do not auto-share, and passing a singleton to a collection parameter or explicit grouping key treats it as a participating domain.
- **`broadcast(x)`**: pins a finite multi-row table or column as a read-only `list` for every call in the run or iteration (`[]` if empty). Works in row and grouped calls alike.
- **`latest(x)`**: samples the last committed row in logical order at the start of the call (`1.5` here) and keeps that sampled value for the duration of the call and any retries. While an upstream input is still open with no committed row, `latest` waits. On closed empty input, it fails. `latest` works on tables or columns in row and grouped calls, and rejects temporary (`temp`) inputs.

With `broadcast(tiers.value)` (`[10.0, 50.0]`) and `latest(rates.value)` (`1.5`), `priced` yields `[31.0, 122.0]`, and `by_user` yields `("ada", 22.0)` and `("ben", 82.0)`.

## Streaming, ordering, and row identity

For large tables or slow upstream calls, you often want downstream stages to start before an entire table finishes - and to keep cached identities stable when an expanding function inserts or reorders rows:

```python
# ops/stream.py
from collections.abc import Iterator
from ._types import Chunk

def normalize(name: str) -> str:
    return name.strip().upper()

def total_chars(items: Iterator[str]) -> int:
    return sum(len(item) for item in items)

def split_sections(text: str) -> list[Chunk]:
    return [Chunk(*part.split(":", 1)) for part in text.split("|")]
```

```tlane
from "ops/stream.py" import normalize, total_chars, split_sections

type Chunk { section_id: str, body: str }

let names = [" ada ", "ben", "cam"]
let clean = normalize(names.value)
let char_count = total_chars(clean.value group all, @order="ready")

external notes: { key id: str, text: str }
let chunks = split_sections(notes.text, @key="section_id")
```

- **`list[T]` inputs**: wait for the entire table, group, or window to finish before calling Python.
- **`Iterator[T]` inputs**: pull rows while an upstream producer is still yielding, overlapping work with bounded memory.
- **`@order="input"` (default)**: delivers rows in input order.
- **`@order="ready"`**: delivers concurrent row completions as they finish, keeping aligned columns paired and recording the order for reproducible replay. Here `char_count` is `[9]`.
- **Row identity vs. `_pos`**: every row has an identity separate from its display position `_pos`. One-to-one maps inherit their parent's identity, while `list`/`Iterator` expansions combine scope identity (parent, group key, window, or rank) with a 0-based emission index.
- **Emitted keys (`@key`)**: if an edit to a `notes` row inserts `"preface:ok|"` before `"intro:hi|body:bye"`, positional emission indices shift and invalidate downstream caches. `@key` replaces the emission index with one or more stable, non-nullable record fields (`int`, `float`, `str`, `bool`, or `timestamp`). Here, with `notes` texts `"intro:hi|body:bye"` and `"intro:solo"`, `chunks` holds `("intro", "hi")`, `("body", "bye")`, and `("intro", "solo")`. Composite keys take a list (`@key=["section_id", "body"]`). `@key` requires a `list` or `Iterator` output, is checked on every output table of a multi-output call, and requires uniqueness per logical scope and output table. Both notes may emit `"intro"`, whereas one note emitting `"intro"` twice fails. Keyed children keep their identities across edits to the parent's values (such as inserting `"preface:ok|"`) as long as the parent row identity, function code, constants, and referenced columns stay unchanged. Changing the function's code gives them new identities. Rows of `external` tables keep `_id` across edits, while literal rows are identified by content, so editing a literal gives its rows and descendants new identities. Downstream steps still reuse cached results wherever their input values are equal.

## Modules, functions, configured ops, and actors

### Modules

Each `.tlane` file has its own namespace: names are never global across files, and imports do not transitively re-export.

```tlane
// types.tlane
type Score { id: str, value: float }
```

```tlane
// models/small.tlane
import "types.tlane"
let scores: Score = [{ id: "q1", value: 0.75 }]
```

```tlane
// models/large.tlane
import "types.tlane"
let scores: Score = [{ id: "q1", value: 0.875 }]
```

```tlane
// main.tlane
import "types.tlane"
import "models/small.tlane" as small
import "models/*.tlane" as models

let baseline: Score = small.scores
let all_scores = [...models.*.scores]
```

- **Unaliased `import`**: exposes that file's own top-level definitions directly.
- **Aliased `import ... as alias`**: qualifies bindings (`small.scores`) and imported types (with `import "types.tlane" as t`, write `t.Score` in `external` declarations or union patterns, while Python still uses the generated name `Score`).
- **Glob imports**: require an alias (`models`) and expand in sorted path order inside spreads (`all_scores` holds `("q1", 0.875)`, then `("q1", 0.75)`).
- **External Git dependencies**: prefix the dependency alias with `@` (`import "@shared/pipeline.tlane" as shared`).

### Reusable subgraphs, ops, and actors

Beyond splitting pipelines into modules, Tensorlane provides three constructs for reusable logic, one-time configuration, and sequential state:

```python
# ops/components.py
def apply_rate(amount: float, rate: float) -> float:
    return amount * (1.0 + rate)

class LinearScorer:
    def __init__(self, weight: float, bias: float) -> None:
        self.weight, self.bias = weight, bias

    def __call__(self, x: float) -> float:
        return x * self.weight + self.bias

class RunningSum:
    def __init__(self, start: float) -> None:
        self.total = start

    def __call__(self, x: float) -> float:
        self.total += x
        return self.total
```

```tlane
from "ops/components.py" import apply_rate, LinearScorer, RunningSum

fn with_tax(items, rate) {
  let taxed = items extend { total = apply_rate(taxed.amount, rate = rate) }
  let brief = taxed pick { id, total }
  return (taxed, brief)
}

op scorer = LinearScorer(weight = 2.0, bias = 1.0)
deterministic actor acc = RunningSum(start = 10.0)

let eu = [{ id: "e1", amount: 40.0 }]
let first = [1.0, 2.0]
let second = [5.0]
let (eu_billed, eu_brief) = with_tax(eu, 0.25)
let scores = scorer(first.value)
let step1 = acc(first.value)
let step2 = acc(second.value)
```

- **`fn` (graph macro)**: factors a reusable subgraph and expands statically at compile time (no recursion). Its body may declare `let` (with optional `temp`, `store`, or `disk` prefix), `op`, and `actor` bindings and must end with `return` (one table or a tuple). Free names resolve in the defining module and arguments in the caller's scope (unused arguments still resolve but emit no operations). Each expansion creates fresh local actors. Here `eu_billed` is `("e1", 40.0, 50.0)` and `eu_brief` is `("e1", 50.0)`.
- **`op` (configured operation)**: instantiates a callable class once with constant constructor arguments (such as loaded weights or fixed parameters) instead of rebuilding it per row. Here `scores` is `[3.0, 5.0]`.
- **`actor` (stateful service)**: instantiates a class with constant constructor arguments and preserves mutable state sequentially across call sites in source order (including across `loop` boundaries). Here `step1` produces `[11.0, 13.0]` and `step2` continues from `13.0` to `[18.0]`. Reading `step1` again adds no transition. A failed call leaves no trace: each retry runs in a fresh process from the actor's last good state. Each `actor` declaration creates an independent instance even with equal constructor arguments, while an imported alias shares that instance. A class with public methods and no `__call__` can also be declared as an `actor` service (callable as an external service, not directly as a table function).
- **`deterministic actor`**: plain `actor` calls bypass caching. `deterministic actor` promises reproducible state transitions so outputs can be cached.

## Loops and feedback

Ordinary graphs must be acyclic. Encapsulate iterative feedback - such as refinement or convergence - inside a `loop` so the outer graph stays acyclic:

```python
# ops/iterate.py
def largest(xs: list[int]) -> int:
    return max(xs)

def double(x: int) -> int:
    return x * 2
```

```tlane
from "ops/iterate.py" import largest, double

let start = [5]
let ramp = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = largest(state.value group all)
  let next_val = double(current.value)
  return current
}
```

- **Seeded feedback**: a spread starting with an outside table (`[...start, ...next_val]`) reads the seed on iteration 1 and the previous iteration's result thereafter.
  - Iteration 1: `state = [5]` -> `current = 5`, `next_val = 10`, new `state = [5, 10]`.
  - Iteration 2: `state = [5, 10]` -> `current = 10`, `next_val = 20`, new `state = [5, 20]`.
  - Iteration 3: `state = [5, 20]` -> `current = 20`, `next_val = 40`, new `state = [5, 40]`, where `current.value >= 20` is `true`, stopping with `ramp = [20]`.
- **Body**: a `loop` body can contain ordinary `let` (with optional `temp`, `store`, or `disk` prefix), `op`, `actor`, Python/Rust calls, and SQL queries over outer and previous-iteration tables.
- **Stop conditions**: require `(max_iters = N)`, an `until` expression (evaluated after each iteration, yielding one non-null boolean), or both.
- **Exports**: `return current` exports one table directly as `ramp`. `return (current, state)` - or omitting `return`, which exports all top-level bindings in the loop - exposes named tables `ramp.current` and `ramp.state`.
- **Unpacking**: like a `fn` tuple return, `let (peak, history) = loop(...) { ... return (current, state) }` binds an explicit `return` tuple by position, so `peak` matches `ramp.current` and `history` matches `ramp.state`. The number of bound names must match the returned tuple, and a loop without `return` cannot be unpacked because its exports have no declared order. Persistence prefixes (`temp`, `store`, `disk`) apply to the whole loop just like on `let ramp = loop ...`, and unpacking does not affect cache identity.
- **Tuning**: target a loop by its binding name (`tune ramp { keep_checkpoints = 3 }`). For an unpacked loop, any of its bound names targets the whole loop (`tune peak { ... }`) for all keys including `persist`. To tune a single inner binding (such as `tune ramp.state`), bind the loop to a single name or tune that binding's operation directly.

## History and tuning

Pin past revisions with `@ref` and keep runtime overrides in `tune` blocks separate from pipeline logic. The example below (continuing with `ramp` from the previous section) illustrates historical reads and tuning rules:

```python
# ops/ops_tune.py
def fee(amount: float) -> float:
    return amount * 0.25

def label(amount: float) -> str:
    return f"${amount:.2f}"

def batch_double(xs: list[int]) -> list[int]:
    return [x * 2 for x in xs]
```

```tlane
from "ops/ops_tune.py" import fee, label, batch_double

let orders = [{ id: "o1", amount: 40.0 }, { id: "o2", amount: 80.0 }]
let summary = orders extend {
  temp raw_fee = fee(summary.amount)
  tag = label(summary.raw_fee)
}

let previous = orders@"review/v1"
let changed = sql`
  SELECT cur.id, cur.amount
  FROM ${orders} cur
  JOIN ${previous} old ON cur.id = old.id
  WHERE cur.amount <> old.amount
`

let nums = [10, 20, 30, 40, 50]
let doubled = batch_double(nums.value, @batch<=4)

tune * { retries = 2, timeout = 30s }
tune fee, label { concurrency = 2 }
tune batch_double { batch = 16, concurrency = 4, replicas = 2, ram = 1GB, cpu = 0.5 }
tune doubled { persist = "disk" }
tune summary.tag { profile = "cpu", cost_per_1k_rows = 0.01 }
tune ramp { keep_checkpoints = 3 }
```

### Historical references (`@ref`)

Pin a table at a past branch, tag, or commit with `@ref` or `@"ref/path"` (such as `orders@"review/v1"`). The example reads the data branch written by an earlier `tl run main.tlane --branch review/v1`. If `o2` had amount `70.0` on that branch, `changed` holds `("o2", 80.0)`.

- Bind a historical reference to a `let` before splicing it into SQL.
- A historical binding exposes the schema that table had at the pinned revision, so columns added in later edits cannot be read from it.

### Tuning (`tune`)

Keep execution settings in top-level `tune` blocks separate from pipeline logic. A rule can target `*` (all local operations), an operation, actor, loop, table, column (`summary.tag`), comma-separated target list (`fee, label`), or imported alias.

Supported keys:
- **`batch`**: overrides the size of `@batch=N` (changing logical windows and cache identity) or `@batch<=N` (changing physical vector width without changing cache identity, or enabling vectorization on a list-taking row function).
- **`replicas`**: positive worker count adding independent compute capacity for operations or actors.
- **`concurrency`**: positive count of concurrent calls overlapped inside one worker.
- **`profile`**: non-empty worker profile name for placement.
- **`cpu`**: CPUs reserved per worker process, including fractions like `0.25` (default `1`). Used for scheduling admission only, since the OS shares cores and does not cap CPU bursts.
- **`ram`**: RAM reserved and enforced per worker process, in bytes or size units like `1.5GB` (default `1GB`).
- **`disk`**: scratch disk reserved per worker process, in bytes or size units (default `4GB`). Each worker process gets at least its reservation, and up to one share of the node's free scratch space per `4GB` reserved.
- **`gpus`**: GPUs reserved per worker process, including fractions like `0.5` to share a device (default `0`).
- **`vram`**: GPU memory reserved per worker process (default `0`). Used for scheduling admission only, since GPU memory cannot be enforced per process, though measured usage is still reported.
- **`cost_per_1k_rows`**: nonnegative cost hint used during planning.
- **`retries`**: positive total attempts including the first (`>= 1`).
- **`timeout`**: positive per-attempt timeout in seconds or duration units (`30s`).
- **`persist`**: `"temp"`, `"auto"`, `"store"`, or `"disk"`. Overrides any inline `temp`, `store`, or `disk` prefix by standard `tune` precedence rules. `"temp"` is rejected wherever durable storage is required (SQL, `latest`, direct targets, `external`, and optional `?` spread fields).
- **`keep_checkpoints`**: positive count of retained intermediate checkpoints on a `loop`.

Precedence and caching:
- Rules resolve per key from broadest to most specific - defaults, imported rules, `*`, operation, table/column, caller overrides - with later rules of equal specificity winning in the same file. Conflicting rules across sibling imports require a common caller override.
- Physical hints (`replicas`, `concurrency`, `profile`, `cpu`, `ram`, `disk`, `gpus`, `vram`, `retries`, `timeout`, `persist`) never invalidate cached results.
- Resource keys apply per worker process, so `replicas = 4` with `cpu = 0.5` reserves two CPUs. A worker process is admitted on a node only when all of its reserved resources fit at once.
