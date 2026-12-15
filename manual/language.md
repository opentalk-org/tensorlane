# Language reference: .tlane, .tvar and fg.toml

This chapter is the reference for the Fieldgraph pipeline language as the `fg-lane` crate implements it today: the lexical syntax shared by `.tlane`, `.trun` and `.tvar` files, every top-level item and expression form, storage tiers, types and their Python and Arrow mappings, table and module naming, Python import specs, every `fg check` rule, the `.tvar` variable and seed format, and the `fg.toml` / `fg.local.toml` manifest. The `.trun` clauses (`project`, `vars`, `tune`, `storage`, `worker`, `run`) are in [trun.md](trun.md); the Python side of ops is in [ops.md](ops.md); SQL semantics are in [sql.md](sql.md).

## File kinds

| File | Holds | Allowed items |
| --- | --- | --- |
| `*.tlane` | Topology: types, ops, tables, views, values | `namespace`, `import`, `from python(...) import`, `type`, `op`, `actor`, `let`, `fn` |
| `*.trun` | Runtime manifest: where and how to run | `import`, `vars`, `project`, `tune`, `storage`, `worker`, `run`, `type` |
| `*.tvar` | Variables and table seeds | `name = expression` pairs only |
| `fg.toml` | Named sources, profiles, codegen targets | `[sources]`, `[profiles.<name>]`, `[[codegen]]` |
| `fg.local.toml` | Uncommitted overrides of `fg.toml` | same sections |

`fg check` reports an item in the wrong file kind: `project`, `vars`, `tune`, `storage`, `worker` and `run` in a `.tlane`, and `namespace`, `from python`, `let`, `op`, `actor` and `fn` in a `.trun`. `import` is allowed in both. `type` is not flagged in a `.trun`. A `vars` item in a `.tlane` is reported and its file is not loaded. Files with any other extension (for example the legacy `.lane`) parse with the same grammar and get no placement check.

```text
fg.toml / fg.local.toml ──► named sources, profiles, [[codegen]]

pipeline.trun ──import──► pipeline.tlane ──import──► lib/scoring.tlane
     │                         │
     └──vars──► dev.tvar       └──from python("ops:text.py")──► ops/text.py
```

Code: crates/fg-lane/src/tvar.rs (`check_ext_items`), crates/fg-lane/src/resolve.rs

## Lexical syntax

### Comments and whitespace

| Form | Meaning |
| --- | --- |
| `// text` | Comment to end of line |
| `# text` | Comment to end of line |
| `/* text */` | Block comment, not nested; an unterminated one is a lex error |

`/*` directly after a letter, digit, `_` or `.` is not a comment start, so module paths such as `import ./models/*` lex as paths. Whitespace and newlines separate tokens. `;` is an optional separator between items at top level and inside blocks.

One rule is line-sensitive: `(` starts a call only when it is on the same line as the end of the callee. `f` on one line and `(x)` on the next are two expressions.

### Identifiers and keywords

An identifier starts with an ASCII letter or `_` and continues with ASCII letters, digits and `_`.

Keywords: `project from import as let op vars fn return loop actor sql stream tune storage worker run type true false none`. `namespace` is recognized only as the first word of a top-level item.

Keywords are accepted wherever the grammar expects a *name*: field names after `.`, keyword-argument names, record keys, table column names, `let` patterns, `type` field names, `.tvar` keys and Python import names. `op`, `actor`, `fn`, `type`, `worker` and `run` names, `fn` parameters and module `import ... as` aliases must be plain identifiers.

### Literals

| Literal | Syntax | Value |
| --- | --- | --- |
| String | `"text"` | Double quotes only. Escapes `\"`, `\\`, `\n`, `\r`, `\t`; any other `\x` stays as the two characters. May span lines. |
| Integer | `42`, `1_000_000` | 64-bit signed; `_` separators allowed |
| Float | `0.5`, `1.5e3`, `2E-4` | A `.` must be followed by a digit |
| Negative number | `-5`, `-0.25` | Unary minus folds into the literal |
| Boolean | `true`, `false` | |
| None | `none` | Null. `None` is an ordinary identifier. |
| Duration | `50ms`, `30s`, `10m`, `2h` | Integer plus `ms`, `s`, `m` or `h`; stored as milliseconds |
| Size | `512B`, `64KB`, `512MB`, `16GB`, `1TB` | Integer plus `B`, `KB`, `MB`, `GB` or `TB`; binary multiples (1KB = 1024 bytes) |

Units are case-sensitive, follow the digits with no space, and take integers only: `1.5GB` and `16 GB` are parse errors, and an unknown suffix such as `5d` is the lex error `unknown unit 'd'`.

### SQL template strings

A backtick string after `sql` is a SQL template: `` sql`SELECT ...` ``. Inside it, `${expression}` interpolates a lane expression; braces and quoted strings inside `${...}` are balanced. A backtick cannot appear inside the template. See [SQL templates](#sql-templates).

### Punctuation and operators

| Token | Use |
| --- | --- |
| `=` `~=` `$=` `$~=` | Assignment with a [storage tier](#storage-tiers); `=` also separates keyword arguments, record entries and inline rows |
| `:` | Type annotation, record entry (`{ k: v }`), schema field |
| `.` | Field access and module paths |
| `...` | Spread inside a list |
| `,` | Separator |
| `?` | Optional type suffix |
| `\|` | Union type separator |
| `( )` `{ }` `[ ]` | Calls and tuples; records and blocks; lists, indexing and type arguments |
| `@` | Version pin (`table@"tag"`) |
| `+` `-` `*` `/` | Arithmetic (`*` and `/` bind tighter; all left-associative); `*` also in `mod.*.table` globs |

Code: crates/fg-lane/src/lexer.rs, crates/fg-lane/src/parse_expr.rs

## Top-level items

### namespace

```tlane
namespace hn_corpus
```

Sets the namespace used in the global names of this file's tables (see [Table names](#table-names)). Without it the namespace is the file stem. One per file; a second one is the error `duplicate 'namespace' declaration`. `.tlane` only.

### import

```tlane
import ./inputs.tlane          // merge the module's bindings into this file's scope
import ./inputs                // the extension may be omitted
import ./models/a as amod      // bindings become amod.<name>
import ./models/*              // every .tlane/.lane file in the directory, as models.<stem>.<name>
import ./models/* as m         // same, as m.<stem>.<name>
import "lib:scoring.tlane"     // named source from fg.toml [sources]; must be quoted
import "github:org/repo@v1.2.0/lib/scoring.tlane"
```

The path is either a quoted string or an unquoted run of names, `.`, `/`, `-` and `*` with no spaces. Unquoted paths cannot contain `:`, so named-source and git specs need quotes (`import lib:scoring.tlane` is a parse error).

Resolution, relative to the importing file's directory:

1. A named-source or git spec resolves through [fg.toml](#fgtoml-and-fglocaltoml); anything else is joined to the directory.
2. If that path is a file it is used; otherwise `.tlane`, `.trun`, `.tvar` and `.lane` are appended in that order.
3. A glob (`dir/*`) loads every `.tlane` and `.lane` file directly in the directory, sorted by name. The alias defaults to the directory name.

Each file is loaded once per project even if imported several times. An import cycle is the error `circular module import: a -> b -> a`.

| Form | How the importer refers to a module binding `metrics` |
| --- | --- |
| `import ./mod` | `metrics` |
| `import ./mod as m` | `m.metrics` |
| `import ./dir/*` | `dir.<stem>.metrics`, or all of them with `from dir.*.metrics` |
| `import ./dir/* as m` | `m.<stem>.metrics`, or `from m.*.metrics` |

The alias only changes local references. The global table name still uses the module's own namespace: `import ./mods/* as m` with `mods/a.tlane` defining `metrics` stores `<project>.a.metrics`.

### from python(...) import

```tlane
from python("./ops.py") import normalize, words
from python("ops:text.py") import (
    normalize,
    words as split_words,
    count,
)
```

Imports top-level functions, classes and module globals from a Python file. The list may be parenthesized with a trailing comma; `name as alias` binds the symbol under `alias`. Each imported callable is an *op* under its local name. Every name must be a top-level `def`, `class` or global of the resolved module (a global is not an op); otherwise `symbol 'x' not found in '...'`. Python record classes (dataclass, `TypedDict`, `NamedTuple`, `Protocol`) must also be declared as a `.tlane` `type`. Source specs are in [Python source specs](#python-source-specs). `.tlane` only.

### type

```tlane
type Span {
    start: int
    end: int
}

type Event = Metric | Checkpoint | State
```

A record lists `name: Type` fields separated by newlines, `,` or `;`. A union lists record names separated by `|`. Types drive `fg codegen`, structural checks and typed generator splits; see [Types](#types).

### op and actor

```tlane
from python("./ops.py") import Embedder, RewardScorer

op embed = Embedder(model_id = "org/model-v1", revision = "main")
actor reward = RewardScorer(length_weight = 0.35)
```

`op name = Class(args)` binds a stateful Python class with its `__init__` arguments; each worker process builds one instance and calls `__call__` per row or batch. `actor name = Class(args)` binds a single long-lived instance whose calls share state. The value must be an imported class, called or bare (`op x = Class`). Calling an imported *function* is the error `op 'x' must instantiate a stateful Python class, not call function 'f'`. Init arguments may be literals, `.tvar` variables, `env(...)`, `secret(...)` and calls of other non-generator ops (lowered to a shared cached value); they cannot be ops, other calls or `stream(...)`. The Python contract is in [ops.md](ops.md).

Declare an `op` before its first use. A use that comes earlier in the file runs the class with no init arguments: `fg check` does not report it.

### let

```tlane
let docs $= { id: str, text: str }              // editable root table
let cleaned $= { from docs; norm $= normalize(cleaned.text) }
let n_tokens $= count(stream(tokens.value))     // N->1 value
let (audio_clips, qc_summary) = audio_qc_stage(raw_sources, 0.4)
let corpus_digest: CorpusDigest $= summarize_corpus(stream(hn_stories.word_count))
```

`let pattern tier expression`. The pattern is a name, a typed name (`name: Type`) or a tuple of patterns (`(a, b)`), used to bind the results of a `fn` or `loop`. The tier sigil is one of `=`, `~=`, `$=`, `$~=`. What the value lowers to:

| Value | Result |
| --- | --- |
| Table block `{ ... }`, `Type`, `Type { ... }` | Table |
| `sql` template | SQL view (or a [snippet](#sql-templates) when ephemeral, without parameters and not a query) |
| Call of a generator op (one that uses `yield`) | Row table (a *split*) |
| Call of any other op | Value |
| `actor Class(...)` | Actor |
| `loop { ... }` | Feedback group |
| `x[T]`, list containing a spread | Table (shorthand for `{ from ... }`) |
| Any list with `$=` or `$~=` | Table with inline rows (non-record items become `{ value: item }`) |
| Literal, list, tuple, record, `env(...)`, `secret(...)` | Constant, substituted where used; the tier is ignored |
| Another name | Alias of the same table or value; no copy |
| `x.return` | Return value of generator `x` |

### fn

```tlane
fn score_items(items) {
    let scored = {
        from items
        quality $= quality_scorer(items.payload)
    }
    let report $= summarize(stream(scored.quality))
    return (scored, report)
}

let (scored, report) = score_items(valid_items)
```

A `fn` is a macro expanded at load time; it creates no runtime node. Parameters are plain names; the body holds items; `return expr` is optional and ends the body. A call is expanded only in `let pattern tier f(args)` and only when the `fn` is defined earlier in item order; argument count must match (`function 'f' expects N arguments, got M`).

Expansion rules:

- Each parameter is replaced by the argument expression, including inside `${...}` SQL interpolations and `sql(...)` parameters.
- Body bindings named in a returned name or tuple take the call-site names; other body bindings become `<first call-site name>__<name>` (for example `scored__helper`).
- With a body, each body binding keeps its own tier and the call-site tier is ignored: `let x $= f(t)` whose body declares `let out = { ... }` and returns `out` produces an ephemeral table. With only `return expr`, the call-site tier applies.
- Returning a `sql` template directly is rejected (`fn 'f' cannot return sql directly`).

A call that appears before the `fn` definition is not expanded and lowers as a call to an unknown op; `fg check` does not report it.

Code: crates/fg-lane/src/parser.rs, crates/fg-lane/src/resolve.rs, crates/fg-lane/src/resolve_expand.rs, crates/fg-lane/src/check.rs

## Storage tiers

The sigil after a `let` pattern or a table column selects persistence (enum `Tier`).

| Sigil | Tier | Tables and views | Columns | Default run target |
| --- | --- | --- | --- | --- |
| `=` | Ephemeral | Internal hashed name, not queryable by its name | Not persisted; recomputed when needed | No |
| `~=` | Cached | Named `<project>.<namespace>.<table>` | Cells persisted in the cache | No |
| `$=` | Stored | Named, stored in the project store | Cells persisted | Yes |
| `$~=` | DiskCached | As `$=`, plus the table's `disk_cache` option (worker NVMe cache) | Same as `$=` | Yes |

- *Default run target*: `fg run file.trun` without `::target` computes every `$=` and `$~=` table, column, view and value. A `run` clause lists targets explicitly ([trun.md](trun.md#run)).
- `$~=` sets `disk_cache` only on a whole table (`let t $~= ...`). On a column it behaves exactly like `$=`.
- `storage` in a `.trun` can override caching per table or column without changing the `.tlane` ([trun.md](trun.md#storage)).
- Tiers never enter op keys; see [caching.md](caching.md).

Code: crates/fg-lane/src/ast.rs (`Tier`), crates/fg-lane/src/lower.rs, crates/fg-lane/src/lower_table.rs

## Expressions

| Form | Example | Notes |
| --- | --- | --- |
| Name | `docs` | A binding, op, `.tvar` variable or module path segment |
| Field access | `docs.text`, `t.col.field`, `mod.table` | Column, struct field or module member |
| Index | `run[Metric]`, `run["Metric"]` | Typed split of a generator's output |
| Version pin | `docs@"v1"` | Table as of a tag |
| Call | `normalize(t.text)`, `Embedder(device = "cuda")(t.text)` | Positional and keyword arguments; chained calls allowed |
| Stream | `stream(t.col, by = "key")` | Ordered stream input for N→1, N→M ops |
| Actor | `actor RerankService(model = m)` | Inline actor |
| Loop | `loop { ... }` | Feedback group |
| SQL | `` sql(k = v)`SELECT ... ${t} ...` `` | View or snippet |
| Table block | `{ from t; c $= f(t.x) }` | Table definition |
| List | `[1, 2, ...xs]` | `...` spreads |
| Tuple | `(a, b)`, `()` | `(x)` is grouping |
| Record | `{ a = 1, b = "x" }`, `{ a: 1 }`, `{}` | |
| Literal | `"s"`, `1`, `0.5`, `true`, `none`, `50ms`, `16GB` | |
| Arithmetic | `a + b * c` | Parsed, not evaluated |

### Names and field access

`t.c` reads column `c` of table `t`; `t.c.f` reads field `f` of a struct column. Inside a table block, the block's own name refers to the table being defined (`cleaned.text` inside `let cleaned = { ... }`). For a value, `v.f` reads field `f` of the value. A path through an aliased or glob import (`m.a.metrics`) names that module's binding. `mod.*.table` is valid only as a `from` source.

### Calls and call options

Arguments bind to the Python signature: positional arguments by position, keyword arguments by name. Three keyword arguments are call options; they are not passed to the op:

| Option | Applies to | Meaning |
| --- | --- | --- |
| `key = "field"` | Generator calls (`let x $= gen(...)`, `from gen(...)`) | Field of each yielded row used as the child `_id`. Default `"id"`. When the field is missing or null, the child `_id` is `<parent _id>/<index>`. In a `from` source, `key = none` always uses positions; on a top-level `let x $= gen(...)` it falls back to `"id"`. `from[key = ...]` takes precedence. |
| `by = "column"` | Generator calls | Partition the input stream by the column's value into 256 hash buckets; each bucket is a separate call. Also read from inside a `stream(...)` argument. |
| `resume = "param"` | Any op call | Name of the op parameter whose type is the resumable state: after a failure or when new input arrives, the call resumes with that parameter set to the last yielded state. |

These are read from the op call itself. `resume` inside `stream(...)` and `tune x(resume = ...)` are not read.

What an argument lowers to:

| Argument | Lowered to |
| --- | --- |
| `t.col` (column of a table or view) | Column input |
| `stream(...)` | Stream input |
| A table name `t` | Whole-row input (rejected for per-row ops; see [Checker rules](#checker-rules)) |
| Value name or `v.f` | Value input |
| Literal, list, tuple, record, `.tvar` scalar, `env(...)` | Constant (part of the recipe key) |
| `secret("NAME")` | Secret: the name is keyed, the value is injected at run time |
| Call of a non-generator op | Shared cached inline value |
| Durations and sizes | Integers (milliseconds, bytes) |
| Arithmetic, `param(...)`, `remote(...)` | `null` |

`env("NAME", default = x)` looks up a `.tvar` variable named `NAME` or its lowercase form first, then the process environment, then `default`. Without a default and with nothing found, it is absent.

### stream(...)

```tlane
let n $= total(stream(words.word))
let per_team $= team_counter(stream(tickets, by = "team"), resume = "state")
let pinned $= replay(stream(events@"v1"))
```

`stream(target, name = value, ...)` passes rows of a table, a column or a pinned version as an ordered stream. Python parameters annotated `Iterator[...]`, `Iterable[...]` or `Generator[...]` must receive `stream(...)`. The only argument the lowerer reads is `by`; other names (`order_by`, `window`, `batch`, `key`, `resume`) are accepted and ignored. `stream(...)` is not allowed in `op`/`actor` init arguments.

### Generator splits and return values

A generator whose yields are typed records produces one row table holding every yielded row, tagged with its type. `x[T]` selects the rows of type `T`:

```tlane
let train_run $= train(stream(examples.y), resume = "start")
let metrics $= train_run[Metric]
let checkpoints $= { from train_run[Checkpoint] }
let both $= [...sft_split[MetricRecord], ...grpo_split[MetricRecord]]
```

- `let m tier x[T]` is shorthand for `let m tier { from x[T] }`.
- `T` must be a `.tlane` record `type` (the table gets its fields) or an imported Python symbol (schema left open); otherwise `unknown split type 'T'`.
- A string selector `x["T"]` filters by that Python type name with an open schema. An integer selector `x[0]` passes and reads the whole source (unverified).
- The selected table has `_id` plus `T`'s fields.

`let r tier x.return` binds the generator's `return` value. `fg check` accepts it; in a test run on this version the job failed with `per-row calls cannot take Result ... yet`.

### Version pins

`table@"tag"` reads a table as of the run tagged `tag` (`run x(..., tag = "v1")` or `fg run --tag v1`). It is valid as a `from` source, inside `stream(...)` and in a SQL interpolation (`${docs@"v1"}`).

### actor expressions

`let r = actor Class(args)` is the inline form of `actor r = Class(args)`. Calls to an actor (`seen $= r(t.text)`) run on its single instance. Generator and actor ops cannot be called inline inside another op's arguments.

### loop

```tlane
let rl = loop {
    let rollouts $~= {
        from generate_rollouts(stream(rl_prompts), ckpts = stream(ckpts))
        reward $= reward_actor(rollouts.prompt, rollouts.response)
    }
    let ckpts $= { from [...base_ckpts, ...grpo_step(stream(rollouts))[CheckpointRecord]] }
}
```

Dependency cycles are allowed only between bindings inside a `loop`; a cycle elsewhere is the error `cyclic dependency outside loop: a -> b -> a`. Bindings inside the loop are ordinary names visible to the rest of the project. The `let` name labels the group and is a valid `run` target. An optional `return expr` parses but does not affect lowering.

### SQL templates

```tlane
let long_docs $= sql(min_len = min_len)`
    SELECT _id, norm
    FROM ${cleaned}
    WHERE length(norm) > :min_len
`
```

- `${t}` interpolates a table, view or split by name and renders its global name, quoted when dotted. `${mod.table}` and `${t@"tag"}` work the same way.
- `sql(name = value, ...)` declares parameters, referenced as `:name` in the SQL text (`::` stays a cast). Values are literals, lists, records, `.tvar` scalars or `env(...)`. Positional parameters are named `p0`, `p1`, ... A `.tvar` scalar with the same name as a `.tlane` `let` wins here.
- An ephemeral binding `let s = sql`...`` with no parameters whose text does not start with `SELECT` or `WITH` is a snippet: `${s}` in a later template pastes its text. `${sql`...`}` without parameters is pasted the same way. Queries are never pasted; they stay view references.
- `UNION`, `WITH RECURSIVE` and, in strict mode, `UNNEST`/`LATERAL` and one-letter aliases after `FROM ${...}`/`JOIN ${...}` are rejected; see [Checker rules](#checker-rules) and [sql.md](sql.md).
- `fg check` infers view schemas with DataFusion but does not report SQL syntax errors or unknown columns; those fail at run time.

### Table blocks

A table block `{ ... }` holds, in any order and separated by newlines or `;`:

| Entry | Syntax | Meaning |
| --- | --- | --- |
| Source | `from expr` | Where rows come from |
| Keyed source | `from[key = "field"] gen(...)` | Generator source with an explicit child key; `key = none` for positional ids |
| Schema field | `name: Type` | Declared column; a trailing `,` is allowed |
| Computed column | `name tier expr` | One value per row |
| Typed column | `name: Type tier expr` | Computed column with a declared type |
| Tuple column | `(a, b) tier expr` | Unpack a tuple or record result into several columns |

Source forms:

| Source | Example |
| --- | --- |
| Table, view, split or alias | `from docs`, `from amod.metrics` |
| Generator call (1→N) | `from words(cleaned.norm)` |
| Typed split | `from train_run[Checkpoint]` |
| SQL template | `` from sql(adapter = name)`SELECT ... FROM ${requests} WHERE adapter = :adapter` `` |
| Pinned version | `from docs@"v1"` |
| Union of writers | `from [...a, ...b]` or several `from` lines |
| Glob of modules | `from m.*.metrics` (one source per module) |
| Literal rows | `from [{ id = "A", delta = -5 }]` |

A block with no `from` is an editable root table: its rows come from inline rows, a `.tvar` seed or `fg table append/upsert/delete`. Several sources make a multi-writer table; in strict mode, or when the block declares schema fields, all sources must agree on non-system columns and compatible types. `from [a, b]` without `...` is a literal row list, not a union.

Every table has the system columns `_id`, `_pos`, `_job`, `_parent`, `_call` and `_source`.

Typed tables and inline rows:

```tlane
type Doc {
    id: str
    text: str
}

let docs $= Doc                                  // root table with Doc's fields
let notes $~= Note {                              // Note's fields plus a computed column
    size $= size(notes.text)
}
let rl_prompts $= { id: str, prompt: str } = [   // inline rows after the block
    { id: "p_01", prompt: "..." },
]
let seeds $= [                                    // stored list of records: inline rows
    { id: "q1", query: "speech" },
]
```

`Type { ... }` merges the type's fields with the block's own fields and columns. Inline rows after `=` must be a list. Inline rows are written to the table on every run (see [Seeding](#seeding)); a `.tvar` seed of the same name replaces them.

Column notes:

- A computed column calls a non-generator op once per row; a generator here is the error `1->1 column on 't' cannot call generator 'g'`.
- `copy $= t.other` projects an existing column.
- A literal value as a column (`label $= "x"`) passes `fg check` but failed at run time in a test on this version.
- For a tuple column, the op returns a `tuple[...]` (unpacked by position) or a record (unpacked by field name); nested tuple patterns are rejected.

Brace disambiguation: `{` starts a record when the first entry is `name =` followed by `,` or `}`, or `name:` followed by a literal, `-`, `[`, `{`, `(`, a lowercase name that is not one of `str int float bool bytes blob json tensor any list`, or a capitalized name followed by `.`, `(`, `+` or `-`. Otherwise it is a table block. As a result, a block whose *first* entry is a schema field typed `dict[...]`, `path`, `timestamp` or `date` parses as a record (`{ p: path }` is a record value). Put another field first.

### Lists, spreads, tuples and records

Lists are `[a, b]` with an optional trailing comma; `...expr` spreads a list into a `from` union. `let x tier [...a, ...b]` with any tier is a multi-writer table. Tuples are `(a, b)`; `()` is the empty tuple. Records are `{ k = v }` or `{ k: v }`; keys are names. Records and lists are constants when passed to ops; a record is also the `refresh = { op = view }` slice form in `.trun`.

### Arithmetic

`+`, `-`, `*` and `/` parse with the usual precedence, but no evaluator exists: an arithmetic expression passed to an op lowers to `null`. Unary minus on a number literal is folded at parse time.

Code: crates/fg-lane/src/parse_expr.rs, crates/fg-lane/src/lower_table.rs, crates/fg-lane/src/lower.rs, crates/fg-lane/src/plan.rs, crates/fg-lane/src/dag.rs

## Types

### Type expressions

```text
Type      = Name | list[Type] | dict[Type, Type] | Type?
```

`T?` is nullable. Type names are single identifiers. Built-in names: `str`, `int`, `float`, `bool`, `bytes`, `blob`, `json`, `tensor`, `dict`, `any`, `none`, `None`, `path`, `Path`, `timestamp`, `date`. Any other name must be a `.tlane` `type`.

| `.tlane` type | Python (`fg codegen`) | Arrow assumed by `fg check` for SQL |
| --- | --- | --- |
| `str` | `str` | Utf8 |
| `int` | `int` | Int64 |
| `float` | `float` | Float64 |
| `bool` | `bool` | Boolean |
| `bytes`, `blob` | `bytes` | Binary |
| `Path` | `Path` (imports `pathlib.Path`) | Binary |
| `path` | `Path` | Utf8 |
| `json` | `Any` | Utf8 |
| `tensor`, `any` | `Any` | Utf8 |
| `timestamp` | `timestamp` (bare name, not imported) | Timestamp (µs) |
| `date` | `date` (bare name, not imported) | Date32 |
| `list[T]` | `list[T]` | List |
| `dict[K, V]` | `dict[K, V]` | Map |
| `T?` | `T \| None` | nullable |
| record `R` | class `R` | Struct |
| union `U` | `U: TypeAlias = A \| B` | not mapped |

The Arrow column is what the checker assumes when inferring SQL view schemas; it falls back to Utf8 for unknown names and beyond nesting depth 4. Stored columns get the Arrow type of the values ops return, and inline and JSONL seeds get types inferred from their JSON values.

### Rules

| Rule | Where | Diagnostic |
| --- | --- | --- |
| A record needs at least 2 fields | `type` | `type 'T' has only 1 field ...` |
| No `status` together with `error` or `reason` | `type` | `type 'T' embeds status/error/reason wrapper fields ...` |
| Nesting depth at most 2 | `type` | `type 'T' has nesting depth N (max 2) ...` |
| `dict` inside `list[...]` or `dict[...]` | `type`, schema field | `nested or list-wrapped dict is not allowed ...` |
| Bare `dict` | `type` | `bare 'dict' is not allowed ...` |
| Bare `dict`/`any` (strict) | table schema field | `field 't.f' uses untyped 'dict' ...` |
| `any`/`Any` | `type` | `untyped 'any' is not allowed in type declarations ...` |
| Unknown type name | `type`, schema field | `undeclared custom type 'T' ...` |
| Heavy field (`blob`, `bytes`, `path`, `Path`, `tensor`) with 4 or more other fields | `type` | warning `type 'T' mixes heavy payload field(s) ...` |

Depth counts a record as 1 plus its deepest field; a record field adds that record's depth; `list[list[T]]` adds 1; optional wrappers add nothing. So `type A { b: list[B] }` with `B` a flat record has depth 2.

### Structural compatibility

Where a record type is expected (op parameters annotated with the name of a `.tlane` record `type`, multi-writer tables with declared fields), the actual columns must include every required expected field with a compatible type. Extra fields and different type names are allowed. Compatibility:

- `any`, `Any`, `object` and `json` match anything.
- A nullable actual does not match a required expected type; a missing optional expected field is fine.
- `int` matches `float`. `blob`, `bytes`, `path`, `Path` and `pathlib.Path` are the same type; so are `tensor`, `np.ndarray`, `torch.Tensor` and `Tensor`.
- `list[...]`/`Sequence[...]` and `dict[...]`/`Mapping[...]` compare element types.

### Code generation

`fg codegen file.tlane --out types.py [--style dataclass|typeddict]` writes every `type` reachable from the file through imports, records before unions and dependencies first. `fg codegen --all` runs each `[[codegen]]` entry of `fg.toml`.

- `dataclass` (default): `@dataclass` classes with `__fg_schema_hash__: ClassVar[str]`; optional fields come after required fields with `= None`.
- `typeddict`: `TypedDict` classes plus a module global `_FG_SCHEMA_HASH_<Name>`.

The schema hash is a 16-hex BLAKE3 of the sorted `name:type` pairs. `fg check` compares it with every generated file it finds (each `[[codegen]]` `out`, and any `types.py` next to or one level above an imported Python file) and reports `stale generated type 'T' — run 'fg codegen' to refresh` on a mismatch. Hand-written Python classes without a hash are not checked for staleness, only for a matching `type` name.

Code: crates/fg-lane/src/types.rs, crates/fg-lane/src/types_compat.rs, crates/fg-lane/src/codegen.rs, crates/fg-lane/src/sql_arrow.rs

## Names, modules and sources

### Table names

Every non-ephemeral table, view and generator split gets a global name:

```text
<project>.<namespace>.<table>
```

| Part | Source |
| --- | --- |
| `project` | `project("...")` in the `.trun`; else `--project` / `FG_PROJECT` / the profile's `project`; else the entry file's stem |
| `namespace` | The defining file's `namespace` header; else that file's stem (`main` for inline source) |
| `table` | The binding name as written in the defining file |

Ephemeral (`=`) tables and views get internal names such as `_111c48792f18` or `_e_ec79f41aae` and are not queryable by name. A root table bound with `from_store("ptr")` in a `.tvar` uses `ptr` verbatim. A `.trun`-scoped `fg sql` accepts the short local name as well as the global one.

Two non-ephemeral bindings in different files that resolve to the same `<namespace>.<table>` are the error `duplicate global table name 'ns.t' (defined in a.tlane and b.tlane); add 'namespace <name>' to disambiguate`. Renaming a binding changes its name, not its data; see [caching.md](caching.md).

### Python source specs

The string in `from python("...")`:

| Spec | Resolves to |
| --- | --- |
| `./ops.py`, `ops.py`, `sub/ops` | Relative to the importing file's directory |
| `/abs/path/ops.py` | That path |
| `name:path` | `path` inside the `[sources]` entry `name` of `fg.toml` |
| `github:org/repo@ref`, `github:org/repo@ref/sub`, `github:org/repo@ref#sub` | Shallow clone of the GitHub repository at `ref` |
| `git:<url>@<ref>[#sub]` | Clone of any git URL at `ref` |

Then: a directory resolves to its `__init__.py`, or to all `.py`/`.pyi` files directly inside it; a path without a file is retried with `.py` and `.pyi`. Clones live in `~/.cache/fieldgraph/git/<hash>`; `FG_REFRESH_GIT=1` re-fetches refs that are not full commit SHAs.

A spec with a `..` path segment is rejected: `'../x' uses '../' — declare a named source in fg.toml (e.g. 'name:path.py')`. The loader first canonicalizes specs that start with `.` when the path exists exactly as written, so `from python("../lib/ops.py")` passes when the file exists, while `"../lib/ops"` (no extension) is rejected. Use named sources.

`import` of `.tlane` modules accepts the same named-source and git specs (quoted) and does not reject `..`.

Code: crates/fg-lane/src/names.rs, crates/fg-lane/src/resolve.rs, crates/fg-lane/src/pyast.rs (`resolve_py_source`), crates/fg-lane/src/manifest.rs

## Checker rules

`fg check file.trun|file.tlane` parses, resolves and checks the project. Strict mode is the default; `--no-strict` turns off the rules marked *strict*. `fg run`, `fg plan` and `fg status` check in non-strict mode. Errors fail the command; warnings print as `warning: line:col: message`. `.trun` clause rules are listed in [trun.md](trun.md#checker-rules).

### Loading and resolution

These stop checking at the first failure.

- Lex or parse error at `line:col`.
- File not found (`module file not found`), unreadable `.tvar`, unknown named source (`unknown source 'x' ... (define it under [sources] in fg.toml)`), invalid git spec, failed clone.
- `circular module import: a -> b -> a`.
- `function 'f' expects N arguments, got M`.
- `cyclic dependency outside loop: a -> b`.

### File placement and names

- Item in the wrong file kind ([File kinds](#file-kinds)).
- `duplicate 'namespace' declaration`.
- `duplicate global table name`.

### Type rules

The rules in [Types](#rules), plus `stale generated type`.

### Python imports and ops

- `python import '<spec>': <reason>` (not found, `../`, bad spec, git failure).
- `symbol 'x' not found in '<spec>'`.
- `undeclared custom type 'R'`: an imported Python record class without a `.tlane` `type`.
- `op 'f' returns undeclared custom type 'R'`; `op 'f' parameter 'p' uses undeclared custom type 'R'`.
- *strict*: `op 'f' returns untyped dict/Any`; `parameter 'p' uses untyped dict/Any`; `missing return type`; `parameter 'p' missing type annotation`; `TypedDict 'T' uses total=False`; `record 'T' field 'f' uses untyped dict/Any`.
- `op`/`actor` declarations: `must initialize a Python class`; `unknown op callee 'C'`; `must instantiate a stateful Python class, not call function 'f'`.

### Op calls

- `parameter 'p' of 'f' requires stream(...)`: the parameter is annotated `Iterator`, `Iterable` or `Generator`.
- `cannot pass whole table 't' to 'f'`: pass the columns the op reads.
- `multi-input 1->1 op requires all input columns to share one root group lineage; use an explicit SQL JOIN`: column arguments from tables with different roots and no stream argument.
- `cannot pass Python op 'x' as an argument`.
- `cannot pass stream(...) inside op init arguments`.
- `generator/actor op 'g' cannot be called inline inside arguments`.
- `call 'f(...)' inside arguments cannot be lowered (unknown op)`: any call in arguments that is not `env`, `secret` or a known op.
- `argument 'p' of 'f': missing required field ... / field ... has incompatible type ...`: structural check of a table, stream or record argument against the parameter's record type.

### Tables and columns

- `unknown column 't.c'` (for tables with a closed schema).
- `unknown split type 'T'`; `split selector must be a type name, string, or integer`.
- `` `from f(...)` expects a generator op (`yield` or `list[...]`) ``.
- `1->1 column on 't' cannot call generator 'g'`.
- `multi-writer table 't': source 's' schema mismatch ...` or `column 'c' has type ..., incompatible ...` (strict, or when the block declares fields).
- Tuple columns: `duplicate column name in tuple unpack`, `nested tuple unpack is not supported`, `cannot unpack scalar return`, `unpacked field 'x' not found on record 'R'`, `tuple '...' has N elements, unpack binds M`.

### SQL

- `UNION is not allowed in sql views` (use a multi-writer spread).
- `WITH RECURSIVE CTEs are not allowed` (use `loop`).
- *strict*: `UNNEST/LATERAL is not allowed` (use a 1→N generator).
- *strict*: `single-letter SQL table alias 's' is not allowed`.
- `fn 'f' cannot return sql directly`.

### Warnings

- `unused python import 'x'` (names starting with `_` are exempt).
- `unused ephemeral binding 'x'` (exempt: names starting with `_`, bindings from imported files, and an entry `.tlane` that a sibling `.tlane`/`.trun` imports).
- `unused parameter 'p' in op 'f'` (exempt: `self`, `cls`, names starting with `_`, bodies that are only `...`).
- `op 'f' uses @cache/@lru_cache`; `op 'f' mutates sys.path/sys.modules` (checked across helpers the op reaches).
- `record 'T' embeds status/error fields` (Python records in imported modules).
- `type 'T' mixes heavy payload field(s) ...`.
- `column 't.c' (type 'R') has disjoint field readers ...`: two consumers read non-overlapping fields of one struct column.

### Not checked

`fg check` does not report undefined names (an unknown table, column root, variable or function in an expression passes), unknown keyword arguments in calls or `.trun` clauses, SQL syntax errors or unknown SQL columns. These surface at run time or not at all.

Code: crates/fg-lane/src/check.rs, crates/fg-lane/src/check_imports.rs, crates/fg-lane/src/check_reads.rs, crates/fg-lane/src/check_table.rs, crates/fg-lane/src/check_lint.rs, crates/fg-lane/src/types.rs, crates/fg-lane/src/plan.rs, crates/fg-lane/src/names.rs

## .tvar files

A `.tvar` file is a list of `name = expression` pairs (comments and `;` allowed, no `let`). Keys are names, so keywords work; dotted keys do not. A later key in the same file wins.

```tvar
// dev.tvar
min_len = 5
store_uri = "./.fg_store"
gpu_vram = 8GB
hf_token = secret("HF_TOKEN")

docs = from_jsonl("./docs.jsonl")
raw = from_parquet("hf://datasets/org/repo@main/data/*.parquet")
cases = from_store("cases")
seed_queries = [
    { id: "q_01", query: "distributed speech pipeline", max_clips: 3 },
]
```

| Value | Kind |
| --- | --- |
| `from_jsonl("path")` | Table seed from a JSON Lines file |
| `from_parquet("path-or-uri")` | Table seed from Parquet |
| `from_store("name")` | Root table bound to the store table `name` |
| Non-empty list whose elements are all records | Inline table seed |
| Anything else (literal, list, `env(...)`, `secret(...)`, ...) | Scalar variable |

The first argument of `from_*` must evaluate to a string. Relative paths resolve against the `.tvar` file's directory. `from_parquet` keeps `s3://`, `hf://`, `http://`, `https://` and `file://` URIs as written and accepts `*` globs.

### Binding

- A scalar is visible by its bare name in every `.tlane` and `.trun` of the project: op arguments, `sql(...)` parameters, `env(..., default = name)`, clause arguments.
- `env("NAME")` checks a `.tvar` variable `NAME` or `name` before the process environment, so a `.tvar` can override environment variables.
- A table seed binds to the root table with the same local name (top level of the entry file or of a module imported without `as`), and writes to its global name. A seed whose name matches no table creates a table under the bare name.
- `vars` lines in a `.trun` are merged in order; `--var-file` files (repeatable) on `fg check`, `fg run`, `fg plan`, `fg explain` and `fg status` are merged after them; later entries win. A `.tvar` seed replaces `.tlane` inline rows of the same table.

### Seeding

Before a run, root tables are seeded:

| Seed | Behaviour |
| --- | --- |
| Inline rows (`.tvar` list or `.tlane` inline rows) | Synced on every run: rows are matched by `_id`, then `id`, then a content hash; new rows are appended, changed rows upserted, missing rows deleted |
| `from_jsonl` | Loaded when the table does not exist yet, or with `fg run --replace <table>` |
| `from_parquet` | On a local store, registered without copying; each run probes Parquet footers and registers added or retired files. Otherwise loaded like JSONL. |
| `from_store("name")` | Created empty if missing; rows are managed with `fg table append/upsert/delete` ([cli.md](cli.md)) |

Code: crates/fg-lane/src/tvar.rs, crates/fg-embed/src/lane_seed.rs

## fg.toml and fg.local.toml

```toml
# fg.toml
[sources]
ops = "./ops"
eval_lib = "github:org/eval-lib@3f2a9c1e5b7d4f6a8c0e2b4d6f8a0c2e4b6d8f0a"

[profiles.prod]
store = "s3://bucket/fieldgraph"
cluster = "https://coordinator.example:7443"
project = "calls"

[[codegen]]
file = "pipeline.tlane"
out = "ops/doc_types.py"
style = "typeddict"
```

| Section | Keys | Meaning |
| --- | --- | --- |
| `[sources]` | `name = "spec"` | Named source: a relative path (from the manifest root), an absolute path, or a `git:`/`github:` spec. Used as `name:path` in imports. |
| `[profiles.<name>]` | `store`, `cluster`, `project` | Selected with `--profile <name>` or `FG_PROFILE` |
| `[[codegen]]` | `file`, `out`, `style` | One `fg codegen --all` target (the manifest is found from the current directory); paths are relative to the manifest root; `style` defaults to `dataclass` |

Loading:

1. Starting at the entry file's directory, the loader collects that directory and up to 8 parents, stopping at the first one that contains `.git`.
2. It applies every `fg.toml` from the outermost directory inward, then every `fg.local.toml` the same way; later files override keys.
3. The manifest root is the outermost directory with an `fg.toml` (or, if there is none, with an `fg.local.toml`).

`fg.local.toml` is for uncommitted overrides such as `ops = "../ops-dev"`. While it sets any `[sources]` entry, `fg run --tag` is refused (unless `--scratch`) and `fg export` needs `--allow-local`.

The parser reads one `key = value` per line with optional quotes and `#` comments. Arrays, inline tables, other sections and other keys are ignored.

Code: crates/fg-lane/src/manifest.rs

## Worked example

A project that normalizes documents, splits them into words, counts words and filters with SQL. It checks and runs on this version.

```text
demo/
├── fg.toml
├── ops/text.py
├── pipeline.tlane
├── pipeline.trun
├── dev.tvar
└── docs.jsonl
```

```toml
# fg.toml
[sources]
ops = "./ops"
```

```python
# ops/text.py
from collections.abc import Iterable, Iterator


def normalize(text: list[str]) -> list[str]:
    return [" ".join(t.split()).lower() for t in text]


def words(text: str) -> Iterator[str]:
    yield from text.split()


def count(words: Iterable[str]) -> int:
    return sum(1 for _ in words)
```

```tlane
// pipeline.tlane
from python("ops:text.py") import (
    normalize,
    words,
    count,
)

type Doc {
    id: str
    text: str
}

// Root table: rows come from the .tvar file.
let docs $= Doc

// 1->1 column computed per row and stored.
let cleaned $= {
    from docs
    norm $= normalize(cleaned.text)
}

// 1->N: one child row per yielded word, in column `value`.
let tokens $= {
    from words(cleaned.norm)
}

// N->1: one value over a stream.
let n_tokens $= count(stream(tokens.value))

// Stored SQL view with a parameter bound from the .tvar file.
let long_docs $= sql(min_len = min_len)`
    SELECT
        _id,
        norm
    FROM ${cleaned}
    WHERE length(norm) > :min_len
`
```

```tvar
// dev.tvar
docs = from_jsonl("./docs.jsonl")
min_len = 5
```

```trun
// pipeline.trun
import ./pipeline.tlane
vars ./dev.tvar

project("demo", store = env("FG_STORE", default = "./store"))

tune normalize(batch = Batch(max_items = 64, wait = 20ms), retries = 1)

run prep(
    cleaned,
    tokens,
    n_tokens,
    long_docs,
    description = "Normalize documents, split them into words, count words, and keep documents longer than min_len",
)
```

`normalize` takes and returns lists because `tune ... batch` makes the worker call it once per batch ([trun.md](trun.md#tune)). With `docs.jsonl` holding `{"id":"d1","text":"  Hello   WORLD  "}` and `{"id":"d2","text":"Hi"}`:

```sh
fg check pipeline.trun
fg run pipeline.trun::prep
fg sql pipeline.trun "SELECT _id, value FROM tokens ORDER BY _id"
```

```text
_id                      value
demo.pipeline.docs/d1/0  hello
demo.pipeline.docs/d1/1  world
demo.pipeline.docs/d2/0  hi
```

The tables are `demo.pipeline.docs`, `demo.pipeline.cleaned`, `demo.pipeline.tokens` and `demo.pipeline.long_docs`. `fg run --var-file prod.tvar pipeline.trun::prep` swaps the seed and `min_len` without editing the `.tlane`.

Code: examples/start/ (a smaller bundled project), examples/basics/

## Pitfalls

Behaviour of this version that the checker does not catch:

- An `op` used before its declaration runs with no init arguments.
- A `fn` called before its definition is not expanded.
- A `fn` with body items ignores the call-site tier.
- `{ p: path }` (first field typed `path`, `dict[...]`, `timestamp` or `date`) parses as a record, not a table.
- Arithmetic expressions lower to `null`.
- Undefined names, unknown keyword arguments and SQL errors are not reported.
- `x.return` and literal-valued columns failed at run time in tests.
- `from python("../x.py")` passes when the file exists.
- `fg codegen` emits `timestamp` and `date` without importing them.
- `$~=` on a column is the same as `$=`.

Code: crates/fg-lane/src/lower.rs, crates/fg-lane/src/resolve_expand.rs, crates/fg-lane/src/parse_expr.rs
