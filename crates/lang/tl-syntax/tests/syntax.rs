use tl_syntax::{Binding, Expr, Item, Kind, format, lex, parse};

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
    let Item::External(_, tl_syntax::ExternalSchema::Inline(fields)) = &items[0] else { panic!() };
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

#[test]
fn projections_bind_to_the_immediate_source_in_order() {
    let node = rhs("t@main extend { b = f(t.a) } pick { b, a, } omit { a } extend { a = g(b) }");
    let Expr::Extend { source, cols } = &node else { panic!() };
    assert_eq!(cols[0].names, ["a"]);
    let (base, steps) = source.projections();
    assert_eq!(base, &rhs("t@main extend { b = f(t.a) }"));
    assert_eq!(steps.len(), 2);
    let Expr::Project { fields, omit: false, .. } = steps[0] else { panic!() };
    assert_eq!(fields.iter().map(|f| f.source.as_str()).collect::<Vec<_>>(), ["b", "a"]);
    let Expr::Project { fields, omit: true, .. } = steps[1] else { panic!() };
    assert_eq!(fields.iter().map(|f| f.source.as_str()).collect::<Vec<_>>(), ["a"]);
    assert_eq!(rhs("m + f(t) pick { x } * n"), rhs("m + (f(t) pick { x }) * n"));
    let Expr::Project { source, omit: true, .. } = rhs("[...a pick {id}, ...b] omit {x}") else { panic!() };
    let Expr::List(parts) = *source else { panic!() };
    assert_eq!(parts, [Expr::Spread(Box::new(rhs("a pick {id}"))), Expr::Spread(Box::new(rhs("b")))]);
}

#[test]
fn projection_fields_must_be_distinct_identifiers() {
    for word in ["pick", "omit"] {
        let result = parse(&format!("let bad=t {word} {{}}\nlet good=t"));
        let error = result.unwrap_err().to_string();
        assert!(error.contains("1:11:"), "{error}");
    }
    for word in ["pick", "omit"] {
        for fields in
            ["", ",", "x,x", "a,b,a,", "x y", "x,,", "p.x", "*", "_pos", "int", "1", "f()", "x: a", r#""a""#]
        {
            let text = format!("let out = t {word} {{ {fields} }}");
            assert!(parse(&text).is_err(), "{text}");
            assert!(format(&text).is_err(), "{text}");
        }
    }
    assert!(parse(&format!("let out = t{}", " pick { x }".repeat(500))).is_err());
}

#[test]
fn projection_keywords_remain_contextual_in_bindings_and_arguments() {
    let src = "let pick=omit let omit=pick(pick, omit=omit) extend { a=pick pick=omit omit=a } pick{omit,pick}omit{omit}";
    let mut keywords = tl_core::Set::new();
    let items = tl_syntax::sections(src, &mut keywords).unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(keywords, tl_core::Set::from([src.find("pick{").unwrap(), src.find("omit{").unwrap()]));
    assert_eq!(parse(src).unwrap(), parse(&format(src).unwrap()).unwrap());
}

#[test]
fn incomplete_projection_keeps_the_input_for_editor_queries() {
    let src = "let t=[1] let out=t pick { value } omit {";
    let mut inputs = vec![];
    let mut keywords = tl_core::Set::new();
    let items = tl_syntax::inspect(src, &mut keywords, |offset, source| {
        inputs.push((offset, source.clone()));
    })
    .unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(
        inputs,
        [(src.find("pick").unwrap(), rhs("t")), (src.find("omit").unwrap(), rhs("t pick { value }"))]
    );
}

#[test]
fn format_projection_lists_and_comments() {
    let flat = "let view=[...a pick{id,text,},...b]omit{private}";
    assert_eq!(format(flat).unwrap(), "let view = [...a pick { id, text, }, ...b] omit { private }\n");
    let comments = "let view=t pick{id,// identifier\ntext}omit{/* hidden */private}";
    let formatted = format(comments).unwrap();
    assert!(formatted.contains("  id, // identifier\n  text,\n} omit {"), "{formatted}");
    assert!(formatted.contains("/* hidden */"), "{formatted}");
    assert_eq!(parse(comments).unwrap(), parse(&formatted).unwrap());
    assert_eq!(format(&formatted).unwrap(), formatted);
    let wide = format!(
        "let result = source pick {{ {} }}",
        (0..40).map(|i| format!("f{i}")).collect::<Vec<_>>().join(",")
    );
    let formatted = format(&wide).unwrap();
    assert!(formatted.contains("  f39,\n}"));
    assert_eq!(parse(&wide).unwrap(), parse(&formatted).unwrap());
    assert_eq!(format(&formatted).unwrap(), formatted);
}

#[test]
fn shared_pick_marks_individual_fields_before_and_after_other_projections() {
    let source = "[...a pick {id, debug}, ...b] pick {debug?, id, tag?,} omit {tag} pick {id, debug?}";
    let value = rhs(source);
    let (base, steps) = value.projections();
    assert_eq!(base, &rhs("[...a pick {id, debug}, ...b]"));
    assert_eq!(steps.len(), 3);
    let Expr::Project { fields, .. } = steps[0] else { panic!() };
    assert_eq!(fields.iter().map(|f| f.source.as_str()).collect::<Vec<_>>(), ["debug", "id", "tag"]);
    assert_eq!(
        fields.iter().filter(|f| f.optional).map(|f| f.source.as_str()).collect::<Vec<_>>(),
        ["debug", "tag"]
    );
    let Expr::Project { omit: true, fields, .. } = steps[1] else { panic!() };
    assert!(fields.iter().all(|f| !f.optional));
    let Expr::Project { fields, .. } = steps[2] else { panic!() };
    assert_eq!(fields.iter().map(|f| f.source.as_str()).collect::<Vec<_>>(), ["id", "debug"]);
    assert_eq!(
        fields.iter().filter(|f| f.optional).map(|f| f.source.as_str()).collect::<Vec<_>>(),
        ["debug"]
    );
    assert_eq!(rhs("([...m.*.rows] omit {x}) pick {y?}"), rhs("[...m.*.rows] omit {x} pick {y?}"));
}

#[test]
fn reject_optional_names_outside_shared_pick_and_duplicate_markers() {
    for expr in [
        "a pick {x?}",
        "a omit {x?}",
        "f(a) pick {x?}",
        "[{x:1}] pick {x?}",
        "[] pick {x?}",
        "[...a, {x:1}] pick {x?}",
        "[...a pick {x?}, ...b]",
        "[...a, ...b omit {x?}]",
        "[...a, ...b] omit {x?}",
        "[...a, ...b] extend {y=f(a.x)} pick {x?}",
        "[...a, ...b] pick {x, x?}",
        "[...a] pick {x?, x}",
        "[...a] pick {x?, x?}",
        "[...a] pick {x??}",
        "[...a] pick {?x}",
        "[...a] pick {x}?",
    ] {
        let src = format!("let out = {expr}");
        assert!(parse(&src).is_err(), "{expr}");
        assert!(format(&src).is_err(), "{expr}");
    }
}

#[test]
fn format_optional_pick_preserves_comments_and_trailing_commas() {
    let src = "let t=[...a,...b]pick{id,note ?,}";
    assert_eq!(format(src).unwrap(), "let t = [...a, ...b] pick { id, note?, }\n");
    let src = "let t=[...a,...b]pick{id,// same\nnote ?, tag?}";
    let formatted = format(src).unwrap();
    assert!(formatted.contains("  id, // same\n  note?,\n  tag?,\n}"), "{formatted}");
    assert_eq!(parse(src).unwrap(), parse(&formatted).unwrap());
    assert_eq!(formatted, format(&formatted).unwrap());
}
