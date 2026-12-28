//! Explanations for contextual syntax. Use token positions so examples in
//! comments, ordinary strings and SQL text never turn into language hovers.
use super::{Kind, Text, Value, index::Index, json, syntax};

pub(super) fn explain(name: &str) -> Option<(&'static str, &'static str)> {
    Some(match name {
        "from" | "pkg" => (
            "Import a statically typed Python or Rust operation. Package imports use the locked environment.",
            r#"from "ops.py" import score as rank"#,
        ),
        "import" | "as" => (
            "Bring definitions from a project file into scope. A glob needs an alias.",
            r#"import "models/*.tlane" as models"#,
        ),
        "external" => (
            "Declare an editable source and its schema. A key gives rows stable identities across edits.",
            "external items: { key id: str, price: float }",
        ),
        "type" => (
            "Name a record or a union of record types for generated worker types.",
            "type Item { key id: str, tags: list[str] }",
        ),
        "key" => ("Mark the field used to identify an input row.", "type User { key id: str, name: str }"),
        "let" => (
            "Bind a result. Destructure tuple ports by position and union ports by type.",
            "let (ok: Success, bad: Failure) = parse(rows)",
        ),
        "temp" => (
            "Mark a binding or column as ephemeral without durable storage.",
            "temp let decoded = decode(audio)",
        ),
        "store" => {
            ("Require durable object storage for a binding or column.", "store let features = extract(audio)")
        }
        "disk" => (
            "Require durable storage and keep a local disk cache for fast reads. In tune, reserve scratch disk per worker process (default 4GB, `tune rank { disk = 8GB }`).",
            "disk let embeddings = embed(texts)",
        ),
        "pick" => (
            "Keep or rename columns in the listed order (old as new). On a spread each name is required from every writer. Add ? for a nullable column that may be missing from some writers.",
            "let public_rows = [...a, ...b] pick { id as uid, text? }",
        ),
        "omit" => (
            "Remove the named columns and preserve the order of the remaining columns.",
            "let public_rows = rows omit { private }",
        ),
        "..." => (
            "Append rows from this writer. You can pick or omit columns before combining writers.",
            "let rows = [...a omit { private }, ...b]",
        ),
        "extend" => (
            "Preserve the input rows and add aligned, one-to-one columns. Use a separate let for an expansion or reduction.",
            "let rated = items extend { score = rank(items.price) }",
        ),
        "fn" | "return" => {
            ("Define a reusable subgraph. Calls expand at compile time.", "fn prepare(t) { return clean(t) }")
        }
        "op" => (
            "Configure a worker operation once and use its call signature at each invocation.",
            "op rank = Ranker(scale = 2)",
        ),
        "actor" => {
            ("Create a stateful instance. Calls on the same actor are ordered.", "actor model = Trainer()")
        }
        "deterministic" => (
            "Declare that an actor produces reproducible state transitions for identical inputs.",
            "deterministic actor counter = Counter()",
        ),
        "loop" | "until" | "max_iters" => (
            "Repeat a subgraph to a limit or until its stop condition holds.",
            "let stage = loop(max_iters=5) { let metrics = evaluate(samples) }",
        ),
        "group" | "by" => (
            "Invoke once per distinct key tuple in one driving table. Python lists materialize each group and iterators consume it incrementally.",
            "let totals = sum_orders(orders.amount group by orders.user_id)",
        ),
        "all" => (
            "One invocation over complete input collections. Independent inputs can have different lengths.",
            "let model = train(samples, validation cogroup all)",
        ),
        "cogroup" | "and" => (
            "Invoke once per key in the union of input keys. Missing sides get empty collections. Chain == across inputs and use and for composite keys.",
            "let net = reconcile(orders.amount, payments.amount cogroup by orders.id == payments.uid)",
        ),
        "broadcast" => (
            "Share a complete side collection with each invocation. It does not drive new invocations.",
            "let pages = scrape(sites.url, broadcast(proxies))",
        ),
        "latest" => (
            "Supply the latest side value to the driving invocation.",
            "let answers = predict(prompts, latest(models))",
        ),
        "secret" => (
            "Request a named secret at execution. Keep credentials outside pipeline source.",
            r#"let token = secret("API_TOKEN")"#,
        ),
        "parquet" | "jsonl" => (
            "Read a versioned external file into a typed table.",
            r#"let users: User = parquet("users.parquet")"#,
        ),
        "sql" => (
            "Define a relational result. Interpolate tables or scalar bindings with ${…}.",
            "let paid = sql`SELECT id FROM ${orders} WHERE amount > 0`",
        ),
        "@key" => (
            "Identify emitted rows by one or more output fields.",
            r#"let words = split(texts, @key="word")"#,
        ),
        "@order" => (
            "Choose input order or emit ready results. Order is part of invocation semantics.",
            r#"let pages = fetch(sites, @order="ready")"#,
        ),
        "@batch" => (
            "Use = for logical windows and <= for vectorized row processing. A logical window can produce a different number of rows.",
            "let stats = summarize(events group by events.user, @batch=64)",
        ),
        "@ranks" => (
            "Distribute positions round-robin across independent ranks.",
            "let models = train(samples, @ranks=8)",
        ),
        "tune" => (
            "Set operational hints for an operation, output or wildcard selection.",
            "tune rank { concurrency = 4 }",
        ),
        "persist" => (
            "Choose the persistence tier: \"temp\", \"auto\", \"store\", or \"disk\".",
            r#"tune rank { persist = "disk" }"#,
        ),
        "batch" => (
            "Choose the physical width of a vectorized call or override a logical window size.",
            "tune rank { batch = 32 }",
        ),
        "concurrency" => ("Set the concurrency hint for eligible work.", "tune rank { concurrency = 4 }"),
        "timeout" => ("Limit how long a worker operation may run.", "tune rank { timeout = 30s }"),
        "cpu" => ("Reserve a share of CPUs per worker process (default 1).", "tune rank { cpu = 0.25 }"),
        "ram" => ("Reserve and limit RAM per worker process (default 1GB).", "tune rank { ram = 2GB }"),
        "gpus" => ("Reserve a share of GPUs per worker process (default 0).", "tune train { gpus = 1 }"),
        "vram" => ("Reserve GPU memory per worker process (default 0).", "tune train { vram = 16GB }"),
        "retries" => ("Set the retry budget.", "tune rank { retries = 2 }"),
        "profile" => ("Select a worker profile.", r#"tune rank { profile = "gpu" }"#),
        "replicas" => ("Request actor replicas.", "tune model { replicas = 2 }"),
        "keep_checkpoints" => {
            ("Set the number of checkpoints to retain.", "tune train { keep_checkpoints = 3 }")
        }
        "cost_per_1k_rows" => {
            ("Supply a cost estimate per thousand rows.", "tune rank { cost_per_1k_rows = 0.02 }")
        }
        "tensor" | "list" | "blob" | "bytes" | "int" | "str" | "float" | "bool" | "timestamp" => (
            "Field type. A trailing ? makes the field nullable.",
            "type Clip { key id: str, audio: blob, tags: list[str]?, score: float? }",
        ),
        _ => return None,
    })
}

pub(super) fn hover(doc: &Text<'_>, index: &Index, at: usize) -> Value {
    let Some((name, range)) = index
        .help
        .range(..=at)
        .next_back()
        .and_then(|(&start, (end, name))| (*end >= at).then_some((name, doc.range(start, *end))))
    else {
        return Value::Null;
    };
    let Some((summary, sample)) = explain(name) else { return Value::Null };
    let value = format!("**`{name}`**  \n{summary}\n\n```tlane\n{sample}\n```");
    json!({"range":range,"contents":{"kind":"markdown","value":value}})
}

pub(super) fn folds(doc: &Text<'_>) -> Value {
    let mut stack = Vec::new();
    let mut ranges = Vec::new();
    let tokens = syntax::lex(doc.src)
        .or_else(|e| {
            let at = tl_syntax::syntax_offset(doc.src, &e.to_string());
            syntax::lex(&doc.src[..at])
        })
        .unwrap_or_default();
    for token in tokens {
        let start = doc.coordinates(token.start).0;
        let end = doc.coordinates(token.end).0;
        let (first, last, kind) = match token.text {
            "{" | "[" | "(" => {
                stack.push(start);
                continue;
            }
            "}" | "]" | ")" => (stack.pop().unwrap_or(start), start.saturating_sub(1), "region"),
            _ if token.kind == Kind::Comment => (start, end, "comment"),
            _ if token.kind == Kind::Sql => (start, end, "region"),
            _ => continue,
        };
        if first < last {
            ranges.push(json!({"startLine":first,"endLine":last,"kind":kind}));
        }
    }
    ranges.sort_by_key(|r| r["startLine"].as_u64());
    Value::Array(ranges)
}

pub(super) fn record(index: &mut Index, tokens: &[super::Token<'_>]) {
    for (i, t) in tokens.iter().enumerate() {
        if t.text == "..." {
            index.help.insert(t.start, (t.end, t.text.to_owned()));
        }
        if t.kind != Kind::Ident
            || matches!(t.text, "pick" | "omit" | "store" | "disk") && !index.keywords.contains(&t.start)
        {
            continue;
        }
        let prev = i.checked_sub(1).map(|p| tokens[p].text);
        let option = prev == Some("@") && tokens.get(i + 1).is_some_and(|s| matches!(s.text, "=" | "<="));
        let name = if option { format!("@{}", t.text) } else { t.text.to_owned() };
        if prev != Some(".") && explain(&name).is_some() {
            index.help.insert(t.start, (t.end, name));
        }
    }
}
