//! Keep the positive parser surface represented in a parser-only test. Exhaustive
//! matches force a coverage decision when the compiler adds an AST variant.
use crate::syntax::{Binding, Expr, Item, Kind, lex};
use tl_core::{Result, Set};
use tl_graph::{Schema, TypeSpec};
use tl_source::Vfs;

#[derive(Default)]
struct Coverage {
    forms: Set<&'static str>,
    operators: Set<String>,
    tune: Set<String>,
    scope: Set<String>,
}

impl Coverage {
    fn item(&mut self, item: &Item) {
        let form = match item {
            Item::Import { path, alias, names, .. } => match () {
                _ if path.starts_with("pkg:") => "package",
                _ if path.starts_with('@') && names.is_empty() => "external-module",
                _ if path.starts_with('@') => "external-op",
                _ if path.ends_with(".py") => "python",
                _ if path.ends_with(".rs") => "rust",
                _ if path.contains('*') => "glob",
                _ if alias.is_some() => "alias",
                _ => "module",
            },
            Item::External(_, crate::syntax::ExternalSchema::Named(_)) => "external-named",
            Item::External(_, crate::syntax::ExternalSchema::Inline(fields)) => {
                self.fields(fields);
                "external-inline"
            }
            Item::Record(_, fields) => {
                self.fields(fields);
                "record-type"
            }
            Item::Union(..) => "union-type",
            Item::Let(binding) => {
                self.binding(binding);
                if binding.temp { "temp-let" } else { "let" }
            }
            Item::Op(_, value, actor) => {
                self.expr(value);
                match actor {
                    None => "op",
                    Some(false) => "actor",
                    Some(true) => "deterministic-actor",
                }
            }
            Item::Fn(_, _, body, result) => {
                for item in body {
                    self.item(item);
                }
                self.expr(result);
                "fn"
            }
            Item::Tune(_, hints) => {
                for (key, value) in hints {
                    self.tune.insert(key.clone());
                    self.expr(value);
                }
                "tune"
            }
        };
        self.forms.insert(form);
    }

    fn fields(&mut self, fields: &Schema) {
        for field in fields {
            self.ty(&field.ty);
        }
    }

    fn ty(&mut self, ty: &TypeSpec) {
        use TypeSpec::{Blob, Bool, Bytes, Float, Int, List, Named, Nullable, Str, Tensor, Timestamp};
        let form = match ty {
            Int => "int",
            Str => "str",
            Float => "float",
            Bool => "bool",
            Bytes => "bytes",
            Blob => "blob",
            Timestamp => "timestamp",
            Tensor(dims) if dims.is_empty() => "tensor",
            Tensor(_) => "shaped-tensor",
            Named(_) => "named",
            List(t) => {
                self.ty(t);
                if matches!(t.as_ref(), Named(_)) { "record-list" } else { "list" }
            }
            Nullable(t) => {
                self.ty(t);
                "nullable"
            }
        };
        self.forms.insert(form);
    }

    fn binding(&mut self, binding: &Binding) {
        if let Some(ty) = &binding.ty {
            self.ty(ty);
        }
        if !binding.variants.is_empty() {
            self.forms.insert("alternatives");
        }
        self.expr(&binding.value);
    }

    fn expr(&mut self, e: &Expr) {
        use Expr::{
            Binary, Call, Extend, List, Literal, Loop, Project, Record, Ref, Spread, Sql, Tuple, Version,
        };
        let form = match e {
            Ref(_) => "reference",
            Literal(_) => "literal",
            Sql(_) => "sql",
            Call(name, args) => {
                use crate::syntax::Clause::*;
                for (_, value) in &args.args {
                    self.expr(value);
                }
                if !args.key.is_empty() {
                    self.scope.insert("key".into());
                }
                if args.order.is_some() {
                    self.scope.insert("order".into());
                }
                let words: &[&str] = match &args.scope {
                    Rows if args.batch_limit.is_some() => &["batch<="],
                    Rows => &[],
                    GroupAll => &["group-all"],
                    CogroupAll => &["cogroup-all"],
                    GroupBy(_, Some(_)) => &["group-by", "batch="],
                    GroupBy(_, None) => &["group-by"],
                    CogroupBy(_) => &["cogroup-by"],
                    Window(_) => &["batch="],
                    Ranks(_) => &["ranks"],
                };
                self.scope.extend(words.iter().map(|w| w.to_string()));
                match name.as_str() {
                    "broadcast" => "broadcast",
                    "latest" => "latest",
                    "secret" => "secret",
                    "parquet" => "parquet",
                    "jsonl" => "jsonl",
                    _ => "call",
                }
            }
            Extend { source, cols } => {
                self.expr(source);
                for col in cols {
                    if col.temp {
                        self.forms.insert("temp-column");
                    }
                    self.binding(col);
                }
                "extend"
            }
            Project { source, omit, .. } => {
                self.expr(source);
                if *omit { "omit" } else { "pick" }
            }
            List(items) | Tuple(items) => {
                for item in items {
                    self.expr(item);
                }
                if matches!(e, List(_)) { "list-value" } else { "tuple" }
            }
            Spread(inner) => {
                self.expr(inner);
                "spread"
            }
            Record(pairs) => {
                for (_, value) in pairs {
                    self.expr(value);
                }
                "record-value"
            }
            Version(inner, _) => {
                self.expr(inner);
                "version"
            }
            Binary(a, op, b) => {
                self.expr(a);
                self.expr(b);
                self.operators.insert(op.clone());
                "binary"
            }
            Loop { until, body, result, .. } => {
                for item in body {
                    self.item(item);
                }
                for expr in until.iter().chain(result) {
                    self.expr(expr);
                }
                "loop"
            }
        };
        self.forms.insert(form);
    }
}

#[test]
fn parser_surface() -> Result<()> {
    let mut repo = tl_source::InMemoryVfs::default();
    repo.add(
        "syntax.tlane",
        r#"
        /* imports */
        import "a.tlane"
        import "b.tlane" as b
        import "lib/*.tlane" as lib
        import "@dep/a.tlane" as remote
        from "@dep/a.py" import remote_fn
        from "ops.py" import f
        from "lib.rs" import g
        from pkg "mod.ops" import h
        type A { i: int s: str f: float flag: bool raw: bytes media: blob time: timestamp }
        type B { x: tensor y: tensor[f32, 2] a: A rows: list[A] values: list[int] tag: str? }
        type Event = A | B
        external a: A
        external t: { i: int }
        op op1 = F()
        actor worker = G()
        deterministic actor replica = G()
        fn pair(x) { return (x, x) }
        // expressions
        temp let tmp = a extend { temp v = f(a.i) }
        let (left: A, right: B) = f(t group all)
        let x = f(t group by t.i, @batch=2, @order="ready")
        let y = f(t, a cogroup all)
        let z = f(t, a cogroup by t.i == a.i)
        let w = g(t, broadcast(a), latest(x), @batch<=4)
        let q = g(x, @ranks=3)
        let u = f(t, @key="i")
        let items = [...a, ...t]
        let summary = a pick { i, s } omit { s }
        let row = [{i: 1}]
        let v = t@main
        let key_value = secret("K")
        let data = parquet("file")
        let more = jsonl("file")
        let query = sql`SELECT 1`
        let check = !true || (1 + 2 - 3 * 4 / 5 == 6 && 1 != 2 && 2 < 3 && 3 <= 4 && 4 > 3 && 5 >= 4)
        let durations = [1ms, 1s, 1m, 1h, 1KB, 1MB, 1GB]
        let out = loop(max_iters=2) { let r = f(a) return r }
        tune * { profile="cpu", memory=1GB, batch=2, concurrency=2, retries=2, timeout=1s,
                 disk_cache="off", store=true, cost_per_1k_rows=1, replicas=2, keep_checkpoints=1 }
    "#,
    );
    let mut seen = Coverage::default();
    let mut units = Set::new();
    let sources = crate::leaf::Sources::new(&repo)?;
    for (path, items) in crate::index::parse_in(&sources)?.0 {
        for item in items {
            seen.item(item);
        }
        for token in lex(&repo.text(&path)?)? {
            match token.kind {
                Kind::Comment if token.text.starts_with("/*") => {
                    seen.forms.insert("block-comment");
                }
                Kind::Comment => {
                    seen.forms.insert("line-comment");
                }
                Kind::Symbol if token.text == "!" => {
                    seen.forms.insert("negation");
                }
                Kind::Number => {
                    let unit = token.text.trim_start_matches(|c: char| c.is_ascii_digit() || c == '_');
                    if !unit.is_empty() && unit.chars().all(char::is_alphabetic) {
                        units.insert(unit.to_string());
                    }
                }
                Kind::Ident | Kind::String | Kind::Sql | Kind::Symbol => (),
            }
        }
    }
    let expected = "module alias glob external-module python rust external-op package
        record-type union-type let temp-let op actor deterministic-actor fn tune
        int str float bool bytes blob timestamp tensor shaped-tensor named record-list list nullable
        reference literal sql broadcast latest secret parquet jsonl call external-inline external-named extend temp-column pick omit list-value tuple
        spread record-value alternatives version binary loop block-comment line-comment negation";
    let missing: Vec<_> = expected.split_whitespace().filter(|f| !seen.forms.contains(f)).collect();
    assert!(missing.is_empty(), "missing parser coverage: {missing:?}");
    let keys = |s: &str| s.split_whitespace().map(str::to_owned).collect::<Set<_>>();
    assert_eq!(seen.operators, keys("|| && == != < <= > >= + - * /"));
    assert_eq!(units, keys("ms s m h KB MB GB"));
    assert_eq!(seen.scope, keys("group-all group-by cogroup-all cogroup-by batch= batch<= ranks order key"));
    assert_eq!(
        seen.tune,
        keys(
            "profile memory batch concurrency retries timeout disk_cache
                               store cost_per_1k_rows replicas keep_checkpoints"
        )
    );
    Ok(())
}
