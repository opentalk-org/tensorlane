# Tensorlane language

Use `.tlane` files to describe tables and their dependencies. Python and Rust supply leaf operations. See the [grammar](grammar.ebnf) for syntax and [invocations](#pick-the-scope) for grouping and delivery.

Try the [starter project](cli.md#walkthrough) or [preview the TTS benchmark](reference-pipelines.md#available-workload). For the underlying contracts see [invocation storage](storage.md#invocation-scopes), [output bindings](#choose-the-output) and [batching](#batch-independent-rows).

## Compilation

[`Frontend::compile`](../crates/tl-lang/src/lib.rs) checks the supplied repository snapshot and returns a [`Compilation`](api.md#tl-graph) with a `DesiredGraph` in `graph` and a `SourceMap` in `names`. It checks every visible `.tlane` file, so an error in an independent graph still matters. Selection for a plan happens later. The compiler reads imports through `Vfs` and parses Python and Rust source without launching either runtime.

Use `Frontend::check` for the same validation plus [optional warnings](cli.md#repository-tools). It collects independent diagnostics within each phase and withholds the compilation if any error prevents a complete graph. Local planning uses `compile_proposal` and skips the warning passes. To recover an archived graph the owner uses the same proposal compiler and restores the [recorded inputs](storage.md#local-implementation) from that revision.

A reused frontend keeps parsed Python and Rust syntax for the same path and bytes. [`Frontend::with_python_syntax`](../crates/tl-lang/src/lib.rs) lets the project share Python syntax across short-lived compilation tasks. The [cache](../crates/tl-lang/src/leaf/sources.rs) budgets 1 MiB for retained Python source, paths and entry sizes. Rust spans stay with their frontend. Each compilation rechecks dependencies and pins.

Bind a schema-only SQL validator such as [`tl_sql::validate_view`](../crates/tl-sql/src/schema.rs) when constructing the frontend. The compiler parses each SQL view and resolves its inputs, aliases and projected columns. The validator determines the output schema of the complete query. Editor hints and graph outputs use that same schema. See [current coverage](requirements.md#language-and-projects) for provider and editor limitations.

## Expressions and names

- Names use ASCII letters, digits and underscores. A digit cannot start a name. Leading underscores belong to system columns. Qualify columns as `table.field` or `alias.table.field`.
- Declare each name once per file. Imported definitions and local names must resolve unambiguously. Primitive types and [reserved words](../crates/tl-lang/src/syntax/parser.rs) cannot be shadowed. `group`, `cogroup`, `all`, `by` and `and` are contextual.
- Use `=` for definitions and keyword arguments. Use `==` for comparisons, including every link of an invocation `cogroup by` chain. SQL templates retain SQL operators.
- Strings use double quotes and JSON escapes. Numbers include `1_000`, `-3` and `3e-4`. Durations such as `500ms` or `2h` become seconds. Sizes take an integer and `KB`, `MB` or `GB`. Each step multiplies by 1,024, so `64KB` means 65,536 bytes. Constant comparisons between integers and floats preserve the integer precision, including values above 2⁵³. The other scalar literals are `true`, `false` and `none`.
- Precedence increases from `||` through `&&`, `== !=`, `< <= > >=`, `+ -`, `* /` to unary `! -`. Parentheses group expressions. Comments use `//` or `/* ... */`.
- Pipeline code is declarative. Use SQL for row predicates, `fn` for reusable subgraphs and `loop` for explicit feedback.

## Types and generated records

```tlane
type Order {
  key id: str
  user_id: str
  amount: float
  note: str?
}
```

| Declaration | Meaning |
| --- | --- |
| `int`, `float`, `bool`, `str`, `bytes` | Signed 64-bit integer, 64-bit float, boolean, string or binary value |
| `timestamp`, `blob` | UTC microsecond timestamp or file/directory handle |
| `tensor`, `tensor[f32, 2, 2]` | Dense tensor with optional element type and positive dimensions |
| `T?` | One nullable layer |
| `list[T]` | A stored list of primitive values or flat records |
| `type Event = Metric \| Checkpoint` | Record union with a port for each variant |

Shaped tensors accept `bool`, `f16`, `f32`, `f64`, and signed or unsigned integers of width 8, 16, 32 or 64 such as `i8` or `u32`. Generated Rust records use `Vec<::rs_worker::f16>` for half precision. See the [record SDK](crates/README.md#rust-operator-records).

A Rust parameter of type `rs_worker::Tensor<T>` accepts a tensor with that element type and any compatible shape. Omitting `T` selects `f64`. A projected `tensor[f16,2]` column can supply `rs_worker::Tensor<rs_worker::f16>` or a flat `Vec<rs_worker::f16>`. Binding the argument preserves the declared shape on the source column. The SDK represents timestamps as signed UTC microseconds and validates tensor lengths against the product of the dimensions.

A record can have one primary key. Use concrete annotations. Nested stored lists, recursive records, arbitrary mappings, `Any` and untyped variadic arguments are rejected. A collection of list-valued cells has a separate [delivery wrapper](#delivery-and-shared-inputs). To store a vector in one result, put it in a record field.

A binding annotation also constrains an alias, computation or view. Its output must have compatible fields in the declared order. An inline record may omit a nullable field, including in arguments to operations and constructors. Omitted nullable fields have the value `none`. Unknown fields are errors. A stored list and its elements may be independently nullable, as in `list[int?]?`. Elements of a list of flat records must match their declared fields. Empty and null lists still require a resolvable element type.

The compiler checks generated type names across files. `tl_lang::generate` returns relative paths and file contents for Python dataclasses and Rust records. The caller owns writes. Checked compilation detects drift. Only an exact match to the generated module in the current snapshot lets the checker recover stored tensor types from the pipeline schema. A header alone cannot establish that an apparent nested list represents a list of tensors. Generation diagnoses names that cannot be represented in the target language. Rust keywords that permit raw identifiers use `r#` in generated code. See [code generation](cli.md#repository-tools).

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

An unaliased module import exposes that file's own definitions. A glob needs an alias. A qualified reference such as `bge.embeddings` selects a binding in the imported module. Imports do not transitively re-export names. With `import "types.tlane" as s`, use `s.Order` to identify a record in an external declaration or union pattern. A leaf signature uses its generated name `Order`. This does not introduce a bare `Order` binding into the pipeline.

Paths must stay inside the visible repository or the pinned dependency tree. An `@dep` name selects a [declared Git dependency](cli.md#dependencies). A Python package import requires a pinned package and staged source or signature files. Rust operations are analyzed with their local crate and dependencies. For Cargo workspace inheritance, resolve local dependency paths from the manifest that declares them. Reachable local source and build dependencies, applicable workspace profiles and selected local patches contribute to the operation hash. An alias for an include macro still requires a literal path inside the same repository. See [source checks](requirements.md#repository-boundary) for coverage.

A package import uses the lock and module search root of the repository declaring it. A caller and a direct dependency can use different versions of the same dotted name. The compiler checks the signature and tracks the executable source and parent initializers when present in the snapshot. An installed package can supply staged type declarations. See [package import tests](../crates/tl-lang/src/tests/sources/packages.rs) and [worker loading](runtime.md#native-python-worker).

Python annotation imports resolve against the same snapshot as the operation. For example, a local `pathlib.py` defining its own `Path` cannot supply the standard path type. The checker follows explicit re-exports and rejects an unresolved or cyclic annotation. The same checks apply to imported types in generated field annotations even if the generated file is unchanged. The checker also examines direct and aliased uses of `sys.path` without executing Python.

A Rust wildcard import such as `use types::*;` can supply generated record types. Local declarations and explicit imports take precedence over wildcard names. The checker uses the visible declarations of a child module when following a public re-export. Generation follows module declarations from imported Rust entries. A use in a disconnected source file does not select a record for generation.

Rust signatures can refer to SDK types by qualified path, renamed import or public re-export. An absolute path such as `::rs_worker::Blob` refers to the external crate even if the operation declares a module named `rs_worker`. Use a concrete SDK or generated record type in a type alias. An alias for an arbitrary scalar does not declare a record.

## Values, operators and actors

```tlane
let lr: float = 3e-4
let token = secret("HF_TOKEN")
let prompts: PromptRow = jsonl("data/prompts.jsonl")
let audio: RawAudio = parquet("data/audio.parquet")
op trainer = TrainOp(lr = lr)
actor reward_scorer = RewardScorer(length_weight = 0.35, keyword_weight = 0.65)
```

These fragments assume the relevant imports. The compiler records a secret name and a declared file schema. [Local preview](cli.md#local-preview) verifies selected file inputs against the frozen Git tree. Supplying secret values and reading rows belong to execution. Constructor arguments configure an operation once and remain separate from call arguments.

A relative path in `jsonl` or `parquet` starts at the root of the repository containing the call. A macro that calls `jsonl` uses its own repository. A file input passed to that macro by the caller uses the caller's repository. Use an import to reference a declaration in another repository. Absolute paths and URI schemes require a version provider. The local Git preview only verifies repository files.

An `op` describes a computation. An `actor` represents shared state across calls, including calls outside loops. Each declaration creates a separate instance, even with equal constructor arguments. An imported alias refers to the same instance. Each call is a distinct transition. Referring to the resulting table again adds no transition. Actor outputs normally bypass reuse. `deterministic actor` makes a reproducibility promise. Runtime admission, state replay and shutdown remain [execution requirements](runtime.md#actors-and-loops).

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

`external` declares editable rows using a named or inline schema. Their identity depends on the file and binding name. The [store](storage.md#local-writes-and-reads) accepts edits to that root. The local [Python SDK](cli.md#sdk) submits append, keyed upsert and key deletion through the CLI’s internal upload command. There is no public CLI edit command. `let` binds a table. A scalar literal creates one row with a `value` column. A record literal creates one row with its named fields. A list supplies one row per element. See [multi-output bindings](#choose-the-output). An empty table requires a type annotation.

### Pick, omit and extend

```tlane
let raw = [{ id: 1, text: "hello", debug: 0 }]
let public = raw pick { id, text }
let compact = raw omit { debug }
let report = raw pick { text, id } extend {
  size = count_words(report.text)
} omit { text }
```

`pick` keeps the listed fields in the given order. `omit` keeps the other fields in their existing order. Both work alone or in a left-to-right chain with `extend`. The example assumes an imported `count_words` operation. The report exposes `id` and `size`. An expression can still read `raw.text` through the original binding. A removed name is available for a new computed column.

Use a nonempty comma-separated list of distinct field names. A trailing comma is allowed. At least one field must remain. Each name must exist at that step, except for explicitly optional fields in a [shared spread pick](#spread-tables). These operators are contextual. Bindings, columns and operations can still be named `pick` or `omit`.

A selection preserves the row domain, order, multiplicity, IDs and original column producers. It adds no execution stage. Reordering the same fields changes the visible schema, including the order of `SELECT *`. A named consumer of an unchanged field keeps its original value edge. A removed computed field remains a dependency only where a retained computation needs it.

`extend { ... }` is a postfix operator on a table expression. It preserves rows and inherited fields and adds fresh computed columns. The base can be a reference, inline rows, a call, SQL, a spread, a historical table, a macro result or a loop result. For a multi-output call, bind each table first and extend the table you need. A singleton table can be extended like any other table.

Inside the block, qualify derived fields through the new binding. Acyclic forward references are valid. Each column must produce one value per input row. A tuple such as `(length, first) = word_stats(measured.text)` binds several results. An expansion or reduction can supply the base of `extend`. Inside the block each target needs one aligned result per base row. `temp let` and `temp` columns mark ephemeral data. Use it in ordinary calls or `broadcast`. SQL and `latest` require durable inputs.

### Spread tables

```tlane
let train = [{ id: 1, text: "one", aug: true }]
let test = [{ text: "two", id: 2, extra: 7 }]
let shared = [...train, ...test] pick { id, text }
let separate = [...train omit { aug }, ...test pick { id, text }]
let combined = [...train, ...test] pick { id, text, aug? }
```

Use a shared `pick` to choose columns across all writers. In `combined`, both writers must supply `id` and `text`. The `?` in `aug?` makes the output column `aug: bool?`. Its values are `true` for the training row and `none` for the test row. The name stays `aug`, so read it as `combined.aug`.

- At least one writer must supply each marked field. A misspelling such as `agument?` is an error. Types of supplied values must be compatible. The output stays nullable even when all writers have the field.
- A writer missing every selected field still contributes its rows. For example, `[...test, ...train] pick { aug? }` produces `none` followed by `true`.
- Use `?` only in a shared `pick` on a spread. An individual writer, a bound table and `omit` all require ordinary names. Temporary columns cannot supply optional fields in a stored spread.

Writer-specific projections run first. A shared projection then applies to each writer, including every glob match. For ordinary fields, `shared` is shorthand for `[...train pick { id, text }, ...test pick { id, text }]`. Both `shared` and `separate` yield `id, text` with rows `(1, "one")` and `(2, "two")`. Projected-away columns need never agree. An `extend` after the spread runs over the combined table. A projection on an already bound union selects from the reconciled table.

The union matches visible columns by name. A shared `pick` sets display order, even for a field supplied only by a later writer. Otherwise the first writer sets the order and new nullable fields follow in first-appearance order. Reordering the same selection preserves cache reuse for named consumers. Changing writer order changes row order. A primary key remains unique within its original editable table. A spread can repeat that table, so its output keeps the key values as ordinary fields and assigns each occurrence a distinct row identity.

A required field such as `text: str` must be present in every writer after projection. Fields named `text` and `title` stay separate even at the same position. For a spread without a shared `pick`, you can declare a column nullable where it occurs.

```tlane
type Train { id: int, text: str, aug: bool? }
let train: Train = [{ id: 1, text: "one", aug: true }]
let test = [{ id: 2, text: "two" }]
let rows = [...train, ...test]
```

Here `rows.aug` contains `true` and `none`. A shared `pick { id, text, aug }` would fail because `test` has no `aug` to select. To select from the merged schema, use `let selected = rows pick { id, aug }`.

Numeric widening preserves nullability regardless of writer order. For example, `list[int?]` and `list[float]` yield `list[float?]`. A glob such as `[...models.*.metrics]` selects imported writers. Every occurrence survives, even when the same table appears twice.

### Persistence and reuse

In the [target runtime](runtime.md#cache-and-cost), ordinary results are stored by default. `temp` lets the next operation consume a result directly without a durable payload. A stored result can also reach the next operation while its writer is uploading. `store = "auto"` allows the runtime to drop eligible intermediates that can be replayed safely. `disk_cache` controls local worker residency. [Pins](cli.md#history-and-transfers) protect durable history.

Dependencies follow the values each call observes. In `calculate(orders.amount)` a change to an unrelated note leaves the fee reusable if row membership and order remain valid. Moving an order between users can change both users' grouped totals. [One audio pipeline](storage.md#one-audio-pipeline) shows the same rules across multiple functions.

### SQL and historical references

```tlane
let previous = orders@"review/v1"
let changed = sql`
  SELECT newer.id, newer.amount
  FROM ${orders} newer JOIN ${previous} older ON newer.id = older.id
  WHERE newer.amount <> older.amount
`
```

Use a table binding, scalar binding or literal in a substitution. Bind a version with `@ref` or `@"ref/path"` before referring to it in SQL. Quoted SQL text and comments are preserved. Inside `${...}`, strings use JSON escapes and comments follow pipeline rules. A numeric literal must be one token apart from its leading minus sign. For example, `${1_024KB}` is valid and `${1 024KB}` is invalid. Each pipeline view requires a single read-only `SELECT`, optionally with CTEs. A derived table or a CTE can use `VALUES`. A standalone `VALUES` is not a pipeline view. When concatenating maps, `map_concat` retains the first position of a key and the last value for that key. A null input map produces a null map. Use [`tl sql`](cli.md#local-sql) for interactive `SELECT` or `EXPLAIN` on one published branch. A historical reference in source is resolved during [planning](runtime.md#preparation). The [SQL requirements](requirements.md#sql) distinguish query features from restrictions on pipeline views.

A historical binding exposes the columns it had at the pinned revision. For example, if `public` exposed only `id`, a later edit adding `debug` cannot make `public@old pick { debug }` valid. You can still select `public@old pick { id }` even when another view exposes more of the same stored table.

## Invocations

Choose **which rows belong to one logical call** in the pipeline. Choose **how each argument arrives** and **how many rows come back** in the function signature. Use `tune` to override a batch size or set worker capacity.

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

Tensorlane calls `reconcile` once per user appearing in either table. The user IDs come from each source table, even though Python receives only amounts. Orders arrive as a list and payments as an iterator. The output has columns `user_id` and `value`.

| User | Orders | Payments | Balance |
| --- | --- | --- | ---: |
| A | `[4.0, 5.0]` | `iter([3.0])` | 6.0 |
| B | `[9.0]` | `iter([])` | 9.0 |
| C | `[]` | `iter([5.0])` | −5.0 |

The [Python worker test](../py/tests/test_invocations.py) uses these rows.

## Pick the scope

A clause applies to **all driving arguments** in the call. A driver is a participating table or column. Its row domain identifies which rows correspond and in what order. Columns of the same table stay aligned. A map preserving row IDs also stays aligned with its source. Even two identical inline declarations have independent domains. An alias shares its source domain. A direct SQL column projection preserves input occurrences, including through a column alias. A simple SQL filter can project columns from its ancestor. For a row call on both, the filtered rows drive either argument order. Two independently filtered subsets do not establish correspondence. An `extend` must preserve the domain of its base.

Here `T` means a row or one projected cell. `C[T]` stands for either `list[T]` or `Iterator[T]` for a finite collection. Choose independently for each input. `C` is shorthand in this guide.

| Call | Python inputs | One logical invocation covers |
| --- | --- | --- |
| `f()` | none | once |
| `f(t)` | `T` | one row |
| `f(t.x, t.y)` | `X, Y` | aligned cells of one row |
| `f(t.x group all)` | `C[X]` | the whole column, including an empty column |
| `f(a, b cogroup all)` | `C[A], C[B]` | both complete inputs with independent lengths |
| `f(t.x, t.y group by t.user)` | `C[X], C[Y]` | one user, with both projections in the same order |
| `f(t group by t.user, t.day)` | `C[T]` | one user and day |
| `f(a.x, b.y cogroup by a.id == b.uid)` | `C[X], C[Y]` | one key present on either side |
| `f(a, b.y cogroup by a.id == b.uid)` | `C[A], C[Y]` | a record collection and a projected collection for one key |
| `f(a, b, c cogroup by a.id == b.uid == c.customer)` | `C[A], C[B], C[CRow]` | one key present in any input |
| `f(t, @batch=5)` | `C[T]` | five consecutive rows, with a possible short tail |
| `f(t group by t.user, @batch=5)` | `C[T]` | a window of five within one user |
| `f(t, @batch<=10)` | `list[T]` | one row, with up to ten rows per worker call |
| `f(t, @ranks=8)` | `C[T]` | one of eight independent partitions |
| `f(a, broadcast(b))` | `A, list[B]` | one row of `a` with a shared finite lookup |
| `f(a.x, latest(b.y))` | `X, Y` | one row of `a` with a sampled value |
| `f(a, broadcast(b.y) group by a.k)` | `C[A], list[Y]` | one key of `a` with a shared lookup |
| `f(a, latest(b) group by a.k)` | `C[A], B` | one key of `a` with one sampled row |

Put ordinary positional and named arguments first. Write at most one clause, either `group all`, `group by`, `cogroup all` or `cogroup by`, directly after the last argument. Put invocation options after a comma. The compiler consumes `@batch`, `@ranks`, `@key` and `@order`. Each can appear at most once. Without `@`, the same names pass through to the function.

```tlane
let sessions = sessionize(events.time, scale = 2 group by events.user, events.day, @key="session_id")
```

Only the time values and `scale` reach the function. Pass a grouping column explicitly if Python needs its values. Respect positional-only (`/`) and keyword-only (`*`) markers in the Python signature. Constructors take constants. Scope words are contextual, so a binding called `batch` remains valid.

### Grouping and cogrouping

Use `group` with exactly one driving domain. Use `cogroup` with at least two independent domains. Both global forms invoke once on empty inputs. Every driving argument in either form requires a collection, including a table with a unique grouping key. Keyed scopes with no keys produce no calls. For a group of N rows, `weighted(t.amount, t.weight group by t.user)` receives two aligned collections of length N. The planner counts N input rows.

Use `cogroup by` for a **full outer cogroup** across independent domains. Each chain of `==` comparisons defines one key component. Each `and` introduces another. A single `=` is invalid anywhere in the chain.

```tlane
let daily = reconcile_three(
  a.x, b.y, c.z cogroup by a.id == b.uid == c.customer and a.day == b.date == c.day,
)
```

Every chain must name one column from every participating domain. Names can differ. The compiler requires matching, non-nullable key types. Each domain has one order. Each argument has its own cursor, including two projections of the same domain. If two orders and three payments share a key, there is one invocation with input lengths two and three. When a group is absent on one side, the corresponding collection is empty.

Every keyed output table starts with the grouping columns, in component order. Each name comes from the leftmost column of its chain. Duplicate names or collisions with returned fields are errors. Rename a column in SQL or change the returned record.

SQL templates keep SQL equality (`=`). Use SQL for row joins, predicates, inequalities, filtering and arithmetic.

### Windows and ranks

`@batch=N` and `@ranks=N` take positive integer literals and require one driving domain. Multiple aligned projections are fine. Windows are disjoint and restart at each key. The end of input closes the last short window. Use `@batch=N` alone or with `group by`. Use `@ranks` without a grouping clause or window.

With `@ranks=N`, zero-based position `i` in the input belongs to rank `i % N`. Each rank runs independently, including empty ranks. The target runtime assigns windows and ranks in live input order before applying delivery order within the scope. Frame boundaries and replica counts cannot move a row between scopes. The assignment version (`RoundRobinV1`) and rank count both affect cache identity. There is no implicit merge or communication between ranks. Physical replicas and worker batch size remain separate tuning choices.

### Delivery and shared inputs

- Pass `t` to a generated record parameter to project its required fields. Pass `t.x` to receive a single column. A lone `value` column also supports the short form `f(t)` for a scalar parameter.
- `list[T]` materializes a collection and `Iterator[T]` consumes it incrementally. For `t.vector` storing `list[float]`, `f(t.vector)` can take one `list[float]` per row. `f(t.vector group all)` can take `list[list[float]]` or `Iterator[list[float]]`.
- `broadcast(t)` shares a finite read-only list pinned for the run or iteration. `latest(t)` samples a committed row at the start of the invocation and keeps that version for the duration of the call. Both accept columns. An empty broadcast delivers an empty list.
- `latest` rejects a `temp` table or any projected `temp` field. The planner retains required `store = "auto"` results. In the target runtime, `latest` waits while the input is open and no eligible row has committed. It fails on closed empty input. Choose the most recent committed version and its last eligible occurrence in logical order. Pin both before lookup or physical batching and reuse that sample on retry.
- Constants are shared. A scalar parameter can automatically share a table guaranteed to have exactly one row. Examples include `let x = 42`, `[42]`, a record literal and a single result from a no-driver or global call. An external table, a keyed reduction and SQL `LIMIT 1` give no such guarantee. A collection parameter or an explicit key selects a participating domain, even for a singleton. Shared inputs add dependencies without adding driving rows or grouping dimensions.

## Choose the output

Interpret the outer logical annotation once, after removing any physical batch envelope. Each bound name is a table. A multi-output call runs once and routes results to ports.

| Return annotation | Binding | Rows per call |
| --- | --- | --- |
| `T` | `let a = f(t)` | 1 |
| `list[T]` or `Iterator[T]` | `let a = f(t)` | 0 or more |
| `tuple[A, B]` | `let (a, b) = f(t)` | 1 on each port |
| `tuple[list[A], list[B]]` | `let (a, b) = f(t)` | independently sized lists |
| `list[tuple[A, B]]` or `Iterator[tuple[A, B]]` | `let (a, b) = f(t)` | aligned pairs |
| `A \| B` | `let (a: A, b: B) = f(t)` | one on exactly one port |
| `list[A \| B]` or `Iterator[A \| B]` | `let (a: A, b: B) = f(t)` | each record goes to its own port |

After unpacking the outer sequence, a nested list is a cell. `Iterator[list[T]]` emits one list cell at a time. `tuple[list[T], U]` emits one aligned pair. `list[tuple[list[T], list[U]]]` emits aligned pairs of list cells. Only a top-level tuple of lists gives independent port lengths.

Tuple bindings use position. Union bindings name each generated record exactly once, in any order. A named union such as `type Event = A | B` works like its inline expansion. On input, pass aligned values as an explicit pair `f((t.x, t.y))` for a tuple parameter. A union parameter accepts one compatible record type. When two alternatives have identical fields, a known record type selects the alternative. An anonymous input that matches both is ambiguous.

The following counts apply to a single output table.

| Input | `-> U` | `-> list[U]` | `-> Iterator[U]` |
| --- | --- | --- | --- |
| No driver | 0→1 | 0→N | 0→N |
| Row or aligned cells | 1→1 | 1→N | 1→N |
| `list[T]` or `Iterator[T]` | N→1 | N→M | N→M |
| Two independent collections | N+M→1 | N+M→K | N+M→K |
| Window | ≤N→1 | ≤N→M | ≤N→M |
| Rank | N→1 | N→M | N→M |

**A bare list expands into rows.** An empty list produces zero rows. Returning a list and iterating over its elements have the same logical multiplicity and identities given the same order. Their delivery modes remain distinct in the operation hash. Lists become available on return. Iterators can deliver values earlier. A function annotated `Iterator[U]` may yield or return an iterator. A generator's final return value emits nothing.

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

For `"a b"` both token operations produce two rows with a `value` column. The embedding operation produces one record whose vector field contains two numbers. Record fields never expand the record. Use a table binding for multi-field records. An attached column needs one field per target. Rust uses the analogous outer `Vec<T>` or iterator contract, retaining existing specialized byte and tensor types.

An invocation finishes after every port has a final count, including zero. A valid iterator prefix can be a recovery point. It cannot certify a complete result. A refresh selected through one emitted child recomputes that parent and all of its ports. See [output completion](storage.md#output-completion).

### Result identities

| Scope | Single result | Emitted rows |
| --- | --- | --- |
| Once or global | singleton row | emission index |
| Row | input `_id` | parent ID and emission index |
| Group or cogroup | group key tuple | group key tuple and emission index |
| Window | optional group key and window index | window identity and emission index |
| Rank | rank index | rank index and emission index |

```tlane
let words = split(docs.text, @key="position")
let sessions = sessionize(events group by events.user, @key="session_id")
let edges = build_edges(a, b cogroup by a.id == b.owner, @key=["src", "dst"])
```

`@key` replaces only the emission index for a list or iterator. Two documents can both emit position 0. Emitting position 0 twice within one document on the same port is an error. Uniqueness is per logical scope and port across every frame and accepted attempt. Choose stable fields when insertions or reordering should preserve identity. The compiler checks all key fields on every port. Group and emission keys use non-nullable `int`, `float`, `str`, `bool` or `timestamp` fields.

## Batch independent rows

Choose the operator by asking whether changing the size can change the answer.

| Call on 12 rows | Without tuning | With `tune f { batch = 16 }` |
| --- | --- | --- |
| `f(t, @batch=5)` | Three logical calls on 5, 5 and 2 rows | Equivalent to `@batch=16`. One logical call on 12 rows |
| `f(t, @batch<=10)` | Twelve logical calls, up to 10 rows per worker call | Equivalent to `@batch<=16`. Still twelve logical calls |

The override replaces the size even when it is larger. [Fixed windows](#windows-and-ranks) use the effective size in their cache identity. Vector width leaves per-row results, identities and cache keys unchanged. When identical row calls share a node, the smallest inline limit applies until a `batch` rule overrides it.

For example, the worker can tokenize several documents at once using the following vectorized signature.

```tlane
let words = tokens(docs.text, @batch<=10)
tune tokens {
  batch = 16
  concurrency = 4
  replicas = 8
}
```

| Logical signature | Vectorized worker signature | Required association |
| --- | --- | --- |
| `T -> U` | `list[T] -> list[U]` | exactly B results in input order |
| `T -> list[U]` | `list[T] -> list[list[U]]` | exactly B child lists, including empty lists |
| `T -> Iterator[U]` | `list[T] -> Iterator[tuple[int,U]]` | zero-based batch-local parent index per child |

```python
def tokens(texts: list[str]) -> list[list[str]]:
    return [text.split() for text in texts]
```

For `["a b", "", "c"]` the correct batched expansion is `[["a","b"], [], ["c"]]`. A flat `["a","b","c"]` would describe three single results.

All driving row inputs must agree on batch delivery. Specify `@batch<=N` or supply `batch` through `tune` alone for a vectorized worker. The worker uses its list interface even at B=1. Scalar signatures, grouped calls, windows and ranks cannot use `@batch<=N`. Both sizes must be positive integers.

## Ordering and feedback

```tlane
let transcripts = transcribe(audios)
let responses = serve(transcripts group all, @order="ready")
```

`@order="input"` preserves input order by default. `@order="ready"` permits delivery as producers publish results. Aligned projections share the same permutation and can advance independently. Independent domains have no common clock. A list waits for its scope to close. An iterator can consume finite input before EOF. With an iterator parameter, `serve` can process the first transcript while `transcribe` is still producing later transcripts. See [live streams](runtime.md#live-streams).

Runs use finite snapshots. Submit another run to include subsequent edits. Recorded input order and sampled versions are needed to reproduce a ready-order computation.

Feedback uses the previous iteration's snapshot. See [loop semantics](#graph-macros-feedback-and-tuning).

## What runs today

The [local CLI](cli.md#planning-and-runs) can run stored inline and editable inputs, Python sources and row maps, standalone Rust functions, mixed chains, ordered table spread and pipeline SQL. A stored Python call can also expand a row into a list or iterator, reduce or expand groups, or combine domains by full outer cogroup. The [local invocation cases](verification.md#finite-python-invocations) cover keyed and global scopes, logical windows, ranks including empty ones, physical vector widths, nested list cells, aligned and independent tuples and typed alternatives. Both broadcast and latest can read a closed input. The [local checks](verification.md#local-row-execution) and [growth tests](verification.md#local-row-maps-and-refresh) include multi-block maps, repeated appends and mixed upserts, whole-stage refresh, computed columns, filtered rows paired with their ancestors, shared singleton values and typed empty inputs. Use the [walkthrough](cli.md#walkthrough) to install a worker and start a local run.

The [execution driver](../crates/tl-exec/src/driver.rs) can also [stream](runtime.md#live-streams) selected Python and Rust iterator chains, scalar and vector maps, temporary results, windows and SQL filters and projections. Python scalar maps and calls without drivers can [share an actor](runtime.md#actors-and-loops) across ordered calls. A finite loop can combine Python, standalone Rust and SQL over captured and previous values, then seal and resume [feedback](runtime.md#actors-and-loops). On closed inputs `@order="ready"` uses the recorded input order. See [local grouping limits](runtime.md#workers-and-delivery). Independent iterator producers can feed a Python or Rust cogroup. A producer can also feed multiple eligible operations concurrently. The [Rust worker](cli.md#standalone-rust-workers) supports a subset of expansion, grouping, cogroups, windows, ranks, record arguments and aligned and independent tuple results. The [local SDK](cli.md#sdk) also supports futures on Python actors. A class with public instance methods and no `__call__` can serve SDK calls, but cannot act as a table function. Live streaming through arbitrary branches, hosted actor services, general loop bodies and the full Rust invocation matrix remain open. Predicate refresh and undo cover selected aligned row maps across blocks, including deletion gaps. Deletions and [large edit histories](storage.md#local-writes-and-reads) can cause unnecessary recomputation. Compilation and preview alone establish neither execution nor cache reuse.

The [verification guide](requirements.md#verification) covers the compiler, planner and finite Python worker. The worker can [pull finite global iterator pages](../py/tests/test_delivery.py), including independent cogroup cursors. It accepts a recorded permutation for an in-memory collection and sampled side versions supplied by the caller. It can overlap asynchronous row calls. Collection invocations and vector batches are processed serially within one dispatch.

The [native Python worker](runtime.md#native-python-worker) [captures each iterator result](../py/tests/test_streaming.py) before advancing the generator. It sends the first result immediately, then batches later results and flushes before requesting more input. A background writer checks for pending rows every 10 ms while the generator runs. Frame boundaries can change between runs. A frame by itself does not signal completion.

The [current adapter](../py/tensorlane/_invocation.py) applies a supplied ready-order permutation before slicing windows and ranks. The [target contract](storage.md#invocation-scopes) fixes membership first. The [worker key codec](../crates/tl-python/src/keys.rs) is local to the process. The [store key encoder](../crates/tl-store/src/data/codec.rs) rejects non-finite float keys and normalizes signed zero. Consistent enforcement across worker, replay and storage remains a [runtime requirement](storage.md#values-and-functions).

The full runtime still needs to coordinate state and rank positions across dispatches, deliver ready rows as they complete, record consumed versions and recover incremental edges. See [execution requirements](runtime.md#workers-and-delivery).

## Graph macros, feedback and tuning

A `fn` expands into ordinary graph bindings at compile time. It can return a table or tuple. The caller supplies argument expressions and the result annotation in its own scope. The body resolves free names in the defining module. A parameter or local binding shadows the complete imported namespace with that name. Each expansion creates fresh local actors. Names in arguments must resolve, including when a macro discards the argument. Discarding an expression emits no operation for it. Recursion is invalid.

A `loop` encapsulates iterative state in one outer node. Seed each feedback path. An iteration reads the previous iteration's snapshot. `max_iters` limits iterations and `until` tests a stop condition. An explicit `return` selects exports. With no return, the loop exposes its top-level bindings by name.

A loop requires `until` or a positive `max_iters`. The compiler checks the predicate type and rejects statically known empty or multiple results. After each completed iteration, `until` must yield exactly one non-null boolean. [`InputEvent::iteration`](../crates/tl-exec/tests/loop_stop.rs) validates that result and stops on true or at the bound. The [loop driver](../crates/tl-exec/src/feedback.rs) checks the complete result stream and returns only a sealed final snapshot. See [runtime integration](runtime.md#actors-and-loops) for what the host must supply.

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

`keep_checkpoints` controls how many loop checkpoints to retain for recovery. It does not set the iteration count. Top-level `tune` rules can address all local calls, individual operations, actors, loops, specific columns or imported aliases.

| Key | Accepted values and effect |
| --- | --- |
| `batch` | Positive size. Replaces logical window size or physical vector width. |
| `replicas`, `concurrency` | Positive counts. Replicas add compute capacity. Concurrency overlaps calls within one worker. |
| `retries`, `timeout` | Positive total attempts including the first, positive seconds or duration per attempt. |
| `profile`, `memory` | Nonempty worker profile, positive byte count or size. Explicit pool assignments take priority. |
| `cost_per_1k_rows` | Nonnegative cost for planning. |
| `store` | `true` for storage or `"auto"` for eligible [row maps](runtime.md#cache-and-cost). |
| `disk_cache` | `"auto"`, `"pin"` or `"off"` for local worker storage. |
| `keep_checkpoints` | Positive number of intermediate loop checkpoints. |

Resolve hints per key from defaults through imported rules, file-wide `*`, operation and column rules, then caller overrides from broadest to most specific. Later rules of equal specificity win within one file. Sibling conflicts require a common caller override. Reject unresolved targets, invalid ranges, incompatible hints and overrides on read-only dependency outputs. A [`batch` override](#batch-independent-rows) replaces the size of either batch mode.

## Diagnostics and tooling

Use [the grammar](grammar.ebnf) for syntactic acceptance. Name resolution, typing, schema reconciliation, input alignment, grouping and cycle checks happen after parsing. The [invocation guide](#pick-the-scope) describes the signature checks and runtime validations separately.

`tl_lang::format` returns source with two-space indentation and wraps long lists and calls. [`tl lsp`](cli.md#repository-tools) uses [`Editor::request`](../crates/tl-lang/src/lsp.rs) with a frontend, a repository snapshot and open buffers. It provides diagnostics, semantic tokens and deltas, hover, navigation, references, completion, signatures, symbols, inlay hints, quick fixes, checked table rename and formatting. `Frontend::editor_request` is a single-request convenience method. The lower-level `editor_request` accepts caller-supplied names.

The [editor protocol](../editors/README.md#custom-editors) also provides `tensorlane/graph` and `tensorlane/target`. A graph is a compiler projection. A stored target distinguishes its row domain from the producer of a computed column. Local editing remains available for incomplete statements. Verified live status and actions require a connected Workbench.

## Lowering to Stage 1 DesiredGraph

| Source | Graph representation |
| --- | --- |
| Editable root, inline rows, file read or historical reference | `Input` with a source-specific identity |
| SQL view | `Sql` with normalized references and projected dependencies |
| Pick or omit | A view of the same row input with the surviving column references in display order |
| Spread | `Union` with ordered writer slots `i` and slots `i.j` for the supplied physical output ordinals `j`. A missing nullable field leaves a gap. |
| Operation or computed column | `Compute` with a [typed call](architecture.md#operation-calls), row or grouping slots and projected inputs |
| Loop | `Loop` with body, feedback bindings, stop condition and exports |
| Actor | `ActorSpec` indexed by `ActorId` |

The [graph types](../crates/tl-graph/src/lib.rs) define the exact fields. A derived binding's display name stays in `SourceMap`. Semantic inputs, their slots and the operation determine lineage. `SourceMap::historical` retains local binding names for resolving historical inputs against their own revision. A proposal assigns each historical occurrence a local slot. An extended table retains separate archived ports for the row domain and its added columns. Selecting an inherited field leaves unrelated computed fields unselected. [Version binding](runtime.md#preparation) resolves selected slots before a catalog probe. KEEP rebinding includes loop exports. See the [read and planning paths](architecture.md#planning-and-reads).
