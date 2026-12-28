use crate::fixtures;
use fixtures::no_sql;
use tl_core::Result;
use tl_graph::{Arg, CallSpec, Delivery, OpKind, OpNode, OutputDelivery, TypeSpec};
use tl_lang::{Frontend, generate};
use tl_source::InMemoryVfs;

fn call(node: &OpNode) -> &CallSpec {
    let OpKind::Compute { call, .. } = &node.kind else { panic!("expected compute") };
    call
}

#[test]
fn rust_delivery_can_wrap_list_valued_cells() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "op.rs",
        "pub fn f(xs:Vec<Vec<i64>>)->Vec<Vec<i64>> {xs}
        pub fn total(xs:Vec<Vec<i64>>)->i64 {xs.len() as i64}",
    );
    repo.add(
        "main.tlane",
        r#"from "op.rs" import f,total
        let rows=[[1,2],[3,4]]
        let mapped=f(rows)
        tune f { batch=2 }
        let out=total(rows group all)"#,
    );
    let tl_graph::Compilation { graph, names: map } = Frontend::new(no_sql).compile(&repo)?;
    let mapped = &graph.nodes[&map.tables["main.tlane:mapped"].row.node];
    assert!(call(mapped).vectorized());
    assert_eq!(mapped.outputs[""][0].ty, TypeSpec::Int);
    assert_eq!(call(mapped).output, OutputDelivery::List);
    Ok(())
}

fn pipeline(src: &str, body: &str) -> Result<tl_graph::Compilation> {
    let mut repo = InMemoryVfs::default();
    let definitions = r#"
        type A { i:int }
        type B { j:int }
        type Event = B | A
        external t: { key id:int, x:int, y:int, q:int? }
        external other: { uid:int, day:int }
    "#;
    let src = format!("from \"ops/f.py\" import f, join\n{definitions}\n{src}");
    let formatted = tl_syntax::format(&src)?;
    assert_eq!(formatted, tl_syntax::format(&formatted)?);
    repo.add("main.tlane", formatted);
    repo.add(
        "ops/f.py",
        format!(
            "from ._types import A,B,Event\nfrom typing import Iterator
def join(x:int,y:int)->int: return x+y\n{body}"
        ),
    );
    for (name, data) in generate(&repo)? {
        repo.add(&name, data);
    }
    Frontend::new(no_sql).compile(&repo)
}

#[test]
fn alternatives_bind_by_record_and_preserve_port_identity() -> Result<()> {
    for (ty, delivery) in [
        ("A|B", OutputDelivery::Single),
        ("Event", OutputDelivery::Single),
        ("list[B|A]", OutputDelivery::List),
        ("list[Event]", OutputDelivery::List),
        ("Iterator[A|B]", OutputDelivery::Iterator),
        ("Iterator[Event]", OutputDelivery::Iterator),
    ] {
        let body = format!("def f(x:int)->{ty}: ...");
        let tl_graph::Compilation { graph: g, names: m } = pipeline("let (b:B,a:A)=f(t.x)", &body)?;
        assert_ne!(m.definitions["main.tlane:b"].1, m.definitions["main.tlane:a"].1);
        let a = &m.tables["main.tlane:a"];
        let b = &m.tables["main.tlane:b"];
        assert_eq!(a.row.node, b.row.node);
        assert_eq!(a.row.port.as_deref(), Some("A"));
        assert_eq!(b.row.port.as_deref(), Some("B"));
        assert_eq!(call(&g.nodes[&a.row.node]).output, delivery);
        let renamed = pipeline("let (alpha:A,beta:B)=f(t.x)", &body)?.names;
        assert_eq!(a.row, renamed.tables["main.tlane:alpha"].row);
        assert!(pipeline("let (a:A,b:B)=f(t.x) let bad=join(a.i,b.j)", &body).is_err());
    }
    for pat in ["a", "(a,b)", "(a:A,b:A)", "(a:A,b)", "(a:A,b:C)"] {
        assert!(pipeline(&format!("let {pat}=f(t.x)"), "def f(x:int)->A|B: ...").is_err(), "{pat}");
    }
    Ok(())
}

#[test]
fn positional_ports_keep_alignment_only_for_pairs() -> Result<()> {
    for (ty, delivery) in [
        ("tuple[A,B]", OutputDelivery::Single),
        ("list[tuple[A,B]]", OutputDelivery::List),
        ("Iterator[tuple[A,B]]", OutputDelivery::Iterator),
        ("tuple[list[A],list[B]]", OutputDelivery::Independent),
    ] {
        let body = format!("def f(x:int)->{ty}: ...");
        let src = "let (a,b)=f(t.x)";
        let tl_graph::Compilation { graph: g, names: m } = pipeline(src, &body)?;
        let a = &m.tables["main.tlane:a"];
        let b = &m.tables["main.tlane:b"];
        assert_eq!(a.row.node, b.row.node);
        assert_eq!(a.row.port.as_deref(), Some("0"));
        assert_eq!(b.row.port.as_deref(), Some("1"));
        assert_eq!(call(&g.nodes[&a.row.node]).output, delivery);
        let downstream = pipeline(&format!("{src} let sum=join(a.i,b.j)"), &body);
        assert_eq!(downstream.is_ok(), delivery != OutputDelivery::Independent, "{ty}");
        assert!(pipeline("let (a:A,b:B)=f(t.x)", &body).is_err());
        assert!(pipeline("let a=f(t.x)", &body).is_err());
    }
    Ok(())
}

#[test]
fn every_grouped_port_has_the_leftmost_key_columns() -> Result<()> {
    let src = "let (a,b)=f(t.x,other.day cogroup by other.uid==t.id and t.y==other.day)";
    let m = pipeline(src, "def f(x:list[int],y:Iterator[int])->tuple[A,B]: ...")?.names;
    for (name, payload) in [("a", "i"), ("b", "j")] {
        let table = &m.tables[&format!("main.tlane:{name}")];
        assert_eq!(table.schema.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["uid", "y", payload]);
    }
    let body = "def f(x:list[int])->A: ...";
    let err = pipeline("external s:{i:int} let z=f(s.i group by s.i)", body).unwrap_err();
    assert!(err.to_string().contains("collides"), "{err}");
    assert!(pipeline("let z=f(t.x group by t.q)", body).is_err());
    assert!(pipeline("let z=f(t.x group by t.id)", "def f(x:int)->A: ...").is_err());
    assert!(pipeline("let (a,b)=f(t.x, @key=\"i\")", "def f(x:int)->list[tuple[A,B]]: ...").is_err());
    Ok(())
}

#[test]
fn singletons_are_shared_outside_their_scope_only() -> Result<()> {
    let body = "def f(x:list[int])->int: return sum(x)";
    for value in ["42", "[42]", "f(t.x group all)"] {
        let tl_graph::Compilation { graph: g, names: m } =
            pipeline(&format!("let u={value} let a=join(t.x,u)"), body)?;
        assert_eq!(m.tables["main.tlane:u"].schema[0].name, "value");
        let op = &g.nodes[&m.tables["main.tlane:a"].row.node];
        assert!(matches!(
            call(op).args["pos:1"],
            Arg::Input { delivery: Delivery::Value, .. } | Arg::Literal(_)
        ));
    }
    pipeline("let a=join(t.x,u) let u=f()", "def f()->int: return 1")?;
    pipeline("let u={i:2} let v=f(u.i group by u.i)", body)?;
    pipeline("let s=[1] let u=f(s group all)", body)?;
    assert!(pipeline("let u=f(t.x group by t.id) let a=join(t.x,u.value)", body).is_err());
    assert!(
        pipeline("let u={i:2} let v=f(t.x,u.i cogroup by t.id==u.i)", "def f(x:list[int],y:int)->int: ...")
            .is_err()
    );
    assert!(
        pipeline("let u={i:2} let v=f(u.i,u.i group by u.i)", "def f(x:list[int],y:int)->int: ...").is_err()
    );
    Ok(())
}

#[test]
fn explicit_pairs_and_union_arguments() -> Result<()> {
    pipeline("let s=f((t.x,t.y))", "def f(x:tuple[int,int])->int: return sum(x)")?;
    assert!(pipeline("let s=f((t.x,other.day))", "def f(x:tuple[int,int])->int: ...").is_err());
    pipeline("external a:A let s=f(a)", "def f(x:B|A)->int: ...")?;
    pipeline("external a:B let s=f(a group all)", "def f(x:list[Event])->int: ...")?;
    Ok(())
}

#[test]
fn python_aliases_match_inline_alternatives() -> Result<()> {
    for declaration in ["Either = B | A", "from typing import TypeAlias\nEither: TypeAlias = A | B"] {
        pipeline("let (x:A,y:B)=f(t.x)", &format!("{declaration}\ndef f(x:int)->list[Either]: ..."))?;
    }
    Ok(())
}

#[test]
fn rust_tuples_keep_the_outer_collection_boundary() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "ops.rs",
        r#"
        pub fn paired(x:i64)->Vec<(i64,i64)> {vec![(x,x)]}
        pub fn split(xs:impl Iterator<Item=i64>)->(Vec<i64>,Vec<i64>){
            xs.partition(|x| *x>0)
        }
    "#,
    );
    repo.add(
        "main.tlane",
        r#"
        from "ops.rs" import paired,split
        let rows=[1,2]
        let (a,b)=paired(rows)
        let (c,d)=split(rows group all)
    "#,
    );
    let tl_graph::Compilation { graph, names: map } = Frontend::new(no_sql).compile(&repo)?;
    let delivery = |name| call(&graph.nodes[&map.tables[name].row.node]).output;
    assert_eq!(delivery("main.tlane:a"), OutputDelivery::List);
    assert_eq!(delivery("main.tlane:c"), OutputDelivery::Independent);
    Ok(())
}

#[test]
fn potentially_empty_sql_limit_does_not_create_a_singleton() {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", "def f(a:int, b:int)->int: return a+b");
    repo.add(
        "main.tlane",
        r#"
        from "ops.py" import f
        external a: { x:int }
        external b: { y:int }
        let one=sql`SELECT y FROM ${b} LIMIT 1`
        let out=f(a.x,one.y)
    "#,
    );
    let result = Frontend::new(|_: &str, _: &tl_core::Map<String, tl_graph::Schema>| {
        Ok(vec![tl_graph::Field::new("y", TypeSpec::Int)])
    })
    .compile(&repo);
    assert!(result.unwrap_err().to_string().contains("unrelated row domains"));
}

#[test]
fn grouped_and_expanding_results_cannot_be_attached_columns() {
    for ty in ["list[int]", "Iterator[int]", "A|B", "tuple[list[int], list[int]]"] {
        let target = if ty.starts_with("tuple") { "(a,b)" } else { "a" };
        let src = format!("let z=t extend {{ {target}=f(t.x) }}");
        assert!(pipeline(&src, &format!("def f(x:int)->{ty}: ...")).is_err(), "{ty}");
    }
    assert!(pipeline("let z=t extend { a=f(t.x group by t.id) }", "def f(x:list[int])->int: ...").is_err());
}

#[test]
fn window_tuning_through_any_positional_port_applies_to_the_call() -> Result<()> {
    let code = "def f(x:list[int])->tuple[int,int]: return min(x),max(x)";
    let expected = pipeline("let (lo,hi)=f(t.x, @batch=9)", code)?.names;
    for name in ["lo", "hi", "alias"] {
        let m =
            pipeline(&format!("let (lo,hi)=f(t.x, @batch=2) let alias=hi tune {name} {{batch=9}}"), code)?
                .names;
        for port in ["main.tlane:lo", "main.tlane:hi"] {
            assert_eq!(m.tables[port].row, expected.tables[port].row, "{name}");
        }
    }
    Ok(())
}
