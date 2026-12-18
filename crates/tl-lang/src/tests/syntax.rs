use crate::syntax::{Binding, Expr, Item, Kind, format, lex, parse};

#[test]
fn roundtrip_preserves_comments() {
    let s = "/* input */ external t: { id: int }\n// output\nlet x=f(t group by t.id)";
    let fmt = format(s).unwrap();
    let comments = |src: &str| {
        lex(src)
            .unwrap()
            .into_iter()
            .filter(|t| t.kind == Kind::Comment)
            .map(|t| t.text.to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(comments(s), comments(&fmt));
    assert_eq!(parse(s).unwrap(), parse(&fmt).unwrap());
    assert_eq!(fmt, format(&fmt).unwrap());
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
        "let t = total(stream(t))",
        "let t = { from[key=none] split(x) }",
        "let t = f(broadcast(x,y))",
        "let t = f(latest())",
        "let x = 1 let x = 2",
        "fn foo(x) { let x = 3 return x }",
        "let a = loop { let p = 1 actor p = F() }",
        "from \"file.py\" import a as b, b",
        "let x : Any = 1",
        "let z: int?? = none",
        "let t: list[list[int]] = []",
        "let _pos = 3",
        "let x = events[Metric]",
        "let x = train()[Metric]",
        "let x = [...events[Metric]]",
        "let x = events[Metric]@main",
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
        "let t = a extend { p=f() p=f() }",
        "let t = x extend { (a,a)=f() }",
        "let t = f(x=1,x=2)",
        "let t = { from x }",
        "let t = { key id:str }",
        "let t = x extend {}",
        "let t = x extend {y=f()} extend {y=g()}",
        "external users: User let users=[1]",
        "external users: {id:str x=f()}",
        "external users: {}",
        "temp external users: User",
        "fn f(){ external t: T return t }",
        "let t = x t.p=f()",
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
    let formatted = format(s).unwrap();
    for original in [r#"'\"'"#, r#"'\`'"#, r#"'\${x}'"#, "${x}", "${tbl}"] {
        assert!(formatted.contains(original), "{formatted}");
    }
    assert_eq!(format(&formatted).unwrap(), formatted);
}

#[test]
fn formatter_orders_groups_and_wraps() {
    let src = r#"tune f {batch=5}
let t=a extend {(x,y)=f(a.v,a.p)}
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

let t = a extend {
  (x, y) = f(a.v, a.p)
}

tune * { retries = 1 }

tune f { batch = 5 }
"#;
    assert_eq!(format(src).unwrap(), expected);
    let list = format!("let x = [{}]", vec!["1200"; 30].join(","));
    let pretty = format(&list).unwrap();
    assert!(pretty.contains("  1200,\n]"));
    assert_eq!(parse(&list), parse(&pretty));
}

#[test]
fn external_schema_with_typed_columns_and_invocation_options() {
    let source = r#"external raw: {
      key id: str
      text: str
    }
    let docs = raw extend {
      tokens: list[int] = tokenize(docs.text)
    }
    let chunks = split(docs.tokens, @key="id") extend { n=length(chunks.text) }
    let stats = summarize(chunks group by chunks.id, chunks.category, @batch=128)"#;
    let items = parse(source).unwrap();
    let Item::External(_, crate::syntax::ExternalSchema::Inline(fields)) = &items[0] else { panic!() };
    assert_eq!(fields.len(), 2);
    assert!(fields[0].key);
    let Item::Let(Binding { value: Expr::Extend { cols, .. }, .. }) = &items[1] else { panic!() };
    assert_eq!(cols[0].names, ["tokens"]);
    assert!(cols[0].ty.is_some());
    let Item::Let(Binding { value: Expr::Extend { source: src, .. }, .. }) = &items[2] else { panic!() };
    assert!(matches!(src.as_ref(), Expr::Call(_, args) if args.key == ["id"]));
    assert_eq!(items, parse(&format(source).unwrap()).unwrap());
}

#[test]
fn nesting_limit_reports_an_error() {
    for opener in ["f(", "[", "loop { let x = "] {
        let src = format!("let x = {}1", opener.repeat(500));
        assert!(parse(&src).is_err());
    }
}

#[test]
fn scope_is_contextual_and_options_must_come_last() {
    let source = r#"let by=[1] let all=[2] let where=[3] let count=[4] let ranks=[5]
        let t=f(by,all,where,count,ranks group all,@order="input")
        let x=f(t.a,scale=2 group by t.user,t.day, @batch=8,@key=["position","id"])
        let y=f(a.x,b.y,c cogroup by a.id==b.uid==c.customer and c.d==b.day==a.date,@key="id")
        let z=f(t,by=42,count=3,ranks=1)
        let w=f(t, batch=4, @batch <= 10)"#;
    let formatted = format(source).unwrap();
    assert!(formatted.contains("batch = 4, @batch<=10"), "{formatted}");
    assert!(formatted.contains(", @batch=8, @key="), "{formatted}");
    assert_eq!(parse(source).unwrap(), parse(&formatted).unwrap());
    assert_eq!(formatted, format(&formatted).unwrap());
    for args in [
        "t by k",
        "t all",
        "t by t.id",
        "a,b where a.id==b.uid",
        "t group all group all",
        "t group by t.id, b group by b.uid",
        "t, @resume=true",
        "t, @limit=1",
        "t sort by t.id",
        "t primary key t.id",
        "t cogroup by t.id",
        "a,b cogroup by a.id = b.id",
        "a,b,c cogroup by a.id == b.id = c.id",
        "a,b cogroup by a.id == b.id and a.day = b.day",
        "t group all, scale=2",
        "t, @key=\"id\", scale=2",
        "t group all, @batch=3",
        "t, @batch=1.5",
        "t, @ranks=0",
        "t, @batch=3, @ranks=1",
        "t, @shards=2",
        "t, @batch=1, @batch=2",
        "t, @batch<=1, @batch=2",
        "t, @batch=1, @batch<=2",
        "t, @batch<=0",
        "t, @batch<=4294967296",
        "t, @batch<3",
        "t, @batch>=3",
        "t, @count=3",
        "t, @ranks<=3",
        "t, @ranks=3, @batch<=2",
        "t, @batch<=2, @ranks=3",
        "t group by t.id, @batch<=2",
        "t group all, @batch<=2",
        "a,b cogroup by a.id == b.uid, @batch<=2",
        "broadcast(t, @batch<=2)",
        "t, @follow=true",
        "t count 3",
        "t shards 2",
        "t group by t.id,@order=\"ordered\"",
        "t group by t.id, @key=\"id\", @key=\"id\"",
        "t group by t.id, @order=\"input\", t.other",
        "t, @key=none",
        "t group by t.*",
    ] {
        assert!(parse(&format!("let out=f({args})")).is_err(), "{args}");
    }
}
