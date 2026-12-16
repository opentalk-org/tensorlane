use crate::syntax::{Binding, Expr, Item, Kind, format, lex, parse};

use super::support;

#[test]
fn showcase_roundtrip() {
    for (name, bytes) in support::example().0 {
        if !name.ends_with(".tlane") {
            continue;
        }
        let s = std::str::from_utf8(&bytes).unwrap();
        let tree = parse(s).unwrap();
        let fmt = format(s).unwrap();
        let before: Vec<_> =
            lex(s).unwrap().into_iter().filter(|t| t.kind == Kind::Comment).map(|t| t.text).collect();
        let after: Vec<_> =
            lex(&fmt).unwrap().into_iter().filter(|t| t.kind == Kind::Comment).map(|t| t.text).collect();
        assert_eq!(before, after);
        assert_eq!(tree, parse(&fmt).unwrap(), "{name}");
        assert_eq!(fmt, format(&fmt).unwrap(), "{name}");
    }
}

fn rhs(s: &str) -> Expr {
    let Item::Let(binding) = parse(&format!("let x = {s}")).unwrap().pop().unwrap() else { panic!() };
    binding.value
}

#[test]
fn normalize_literals() {
    for (s, canonical) in [
        ("5m", "300.0"),
        ("500ms", "0.5"),
        ("2h", "7200.0"),
        ("1_024", "1024"),
        ("-1.5e-2", "-0.015"),
        ("64MB", "67108864"),
        ("none", "null"),
        ("-9223372036854775808", "-9223372036854775808"),
        (r#""a\u0042""#, r#""aB""#),
    ] {
        assert_eq!(rhs(s), Expr::Literal(canonical.into()));
    }
    assert_eq!(rhs("1 - 2 * 3 - 4"), rhs("(1 - (2 * 3)) - 4"));
    assert_eq!(rhs("a || b && c == d < e + f / g"), rhs("a || (b && (c == (d < (e + (f / g)))))"));
}

#[test]
fn reject_bad_syntax() {
    for source in [
        "let str = false",
        "let x = 1 let x = 2",
        "fn foo(x) { let x = 3 return x }",
        "let a = loop { let p = 1 actor p = F() }",
        "from \"file.py\" import a as b, b",
        "let x : Any = 1",
        "let z: int?? = none",
        "let t: list[list[int]] = []",
        "let _pos = 3",
        "let x = 1__2",
        "let x = 2e",
        "let x = 1sfoo",
        "let x = 2e500",
        "let y = -9223372036854775809",
        "from \"file.tlane\" import symbol",
        "import \"*.tlane\"",
        "/*",
        "let x = sql`SELECT 1",
        "fn f() { tune * { retries = 1 } return 1 }",
        "let x = loop { tune a {} }",
        "let x = loop(max_iters = 0) {}",
        "type T {x: int x: int}",
        "let t = { from a p=f() p=f() }",
        "let t = { from x (a,a)=f() }",
        "let t = f(x=1,x=2)",
        "let t = { from x } t.p=f()",
    ] {
        assert!(parse(source).is_err(), "accepted {source}");
    }
}

#[test]
fn comments_spans_and_escaped_sql() {
    let s = r#"/* 🌳 */ let x = "µ" // trailing
let t = sql`SELECT '\"' AS a, '\`' AS b, '\${x}' AS c, ${x}
   FROM ${tbl}`"#;
    let tokens = lex(s).unwrap();
    for t in &tokens {
        assert_eq!(t.text, &s[t.start..t.end]);
    }
    assert_eq!(tokens[0].kind, Kind::Comment);
    assert_eq!(tokens.last().unwrap().kind, Kind::Sql);
    assert!(format(s).unwrap().contains(tokens.last().unwrap().text));
}

#[test]
fn formatter_orders_groups_and_wraps() {
    let src = r#"tune f {batch_size=5}
let t={from a (x,y)=f(a.v,a.p)}
tune * {retries=1}
from pkg "mod" import g
type Row{key id:str value:list[int]}
import "helpers.tlane"
from "ops.py" import f"#;
    let expected = r#"import "helpers.tlane"

from "ops.py" import f

from pkg "mod" import g

type Row {
  key id: str
  value: list[int]
}

let t = {
  from a
  (x, y) = f(a.v, a.p)
}

tune * { retries = 1 }

tune f { batch_size = 5 }
"#;
    assert_eq!(format(src).unwrap(), expected);
    let list = format!("let x = [{}]", vec!["1200"; 30].join(","));
    let pretty = format(&list).unwrap();
    assert!(pretty.contains("  1200,\n]"));
    assert_eq!(parse(&list), parse(&pretty));
}

#[test]
fn editable_schema_followed_by_typed_columns_and_stream_opts() {
    let source = r#"let docs = {
      key id: str
      text: str
      tokens: list[int] = tokenize(docs.text)
    }
    let chunks = { from[key=none] split(docs.tokens) }
    let stats = summarize(stream(chunks, by="id", count=128, ranks=4))"#;
    let items = parse(source).unwrap();
    let Item::Let(Binding { value: Expr::Table { fields, cols, .. }, .. }) = &items[0] else { panic!() };
    assert_eq!(fields.len(), 2);
    assert!(fields[0].key);
    assert_eq!(cols[0].names, ["tokens"]);
    assert!(cols[0].ty.is_some());
    let Item::Let(Binding { value: Expr::Table { key, .. }, .. }) = &items[1] else { panic!() };
    assert_eq!(key.as_deref(), Some("none"));
    assert_eq!(items, parse(&format(source).unwrap()).unwrap());
}

#[test]
fn nesting_limit_reports_an_error() {
    for opener in ["f(", "[", "loop { let x = "] {
        let src = format!("let x = {}1", opener.repeat(500));
        assert!(parse(&src).is_err());
    }
}
