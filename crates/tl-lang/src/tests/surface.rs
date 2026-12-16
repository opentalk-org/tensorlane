//! Keep the positive parser surface represented in the published files. Exhaustive
//! matches force a coverage decision when the compiler adds an AST variant.
use crate::syntax::{Binding, Expr, Item, Kind, lex};
use tl_core::{Result, Set};
use tl_graph::{Schema, TypeSpec};
use tl_source::Vfs;

use super::support;

#[derive(Default)]
struct Coverage {
    forms: Set<&'static str>,
    operators: Set<String>,
    tune: Set<String>,
    stream: Set<String>,
}

impl Coverage {
    fn item(&mut self, item: &Item) {
        let form = match item {
            Item::Import { path, alias, names } => match () {
                _ if path.starts_with("pkg:") => "package",
                _ if path.starts_with('@') && names.is_empty() => "external-module",
                _ if path.starts_with('@') => "external-op",
                _ if path.ends_with(".py") => "python",
                _ if path.ends_with(".rs") => "rust",
                _ if path.contains('*') => "glob",
                _ if alias.is_some() => "alias",
                _ => "module",
            },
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
        self.expr(&binding.value);
    }

    fn expr(&mut self, e: &Expr) {
        use Expr::{
            Binary, Call, List, Literal, Loop, Port, Record, Ref, Spread, Sql, Table, Tuple, Version,
        };
        let form = match e {
            Ref(_) => "reference",
            Literal(_) => "literal",
            Sql(_) => "sql",
            Call(name, args) => {
                for (key, value) in args {
                    if name == "stream" && !key.is_empty() {
                        self.stream.insert(key.clone());
                    }
                    self.expr(value);
                }
                match name.as_str() {
                    "stream" => "stream",
                    "secret" => "secret",
                    "parquet" => "parquet",
                    "jsonl" => "jsonl",
                    _ => "call",
                }
            }
            Table { fields, from, cols, .. } => {
                self.fields(fields);
                if let Some(source) = from {
                    self.expr(source);
                }
                for col in cols {
                    if col.temp {
                        self.forms.insert("temp-column");
                    }
                    self.binding(col);
                }
                "table"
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
            Port(inner, _) => {
                self.expr(inner);
                "port"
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
fn showcase_parser_surface() -> Result<()> {
    let repo = support::example();
    let mut seen = Coverage::default();
    let mut units = Set::new();
    for (path, items) in crate::index::parse_repo(&repo)? {
        for item in &items {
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
        reference literal sql stream secret parquet jsonl call table temp-column list-value tuple
        spread record-value port version binary loop block-comment line-comment negation";
    let missing: Vec<_> = expected.split_whitespace().filter(|f| !seen.forms.contains(f)).collect();
    assert!(missing.is_empty(), "missing from docs/example: {missing:?}");
    let keys = |s: &str| s.split_whitespace().map(str::to_owned).collect::<Set<_>>();
    assert_eq!(seen.operators, keys("|| && == != < <= > >= + - * /"));
    assert_eq!(units, keys("ms s m h KB MB GB"));
    assert_eq!(seen.stream, keys("by count ranks resume follow"));
    assert_eq!(
        seen.tune,
        keys(
            "profile memory batch_size concurrency retries timeout disk_cache
                               store cost_per_1k_rows replicas keep_checkpoints"
        )
    );
    Ok(())
}
