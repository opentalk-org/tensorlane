mod fixtures;

use fixtures::no_sql;
use tl_graph::PersistMode;
use tl_lang::Frontend;
use tl_source::InMemoryVfs;
fn repo(src: &str) -> InMemoryVfs {
    let mut fs = InMemoryVfs::default();
    fs.add("a.tlane", format!("from \"o.py\" import plus, total, twice\n{src}"));
    fs.add(
        "o.py",
        r#"
from typing import Iterator
def plus(x:int,y:int)->int:
    return x+y
def total(items:Iterator[int])->int:
    return sum(items)
def twice(x:int)->tuple[int,int]:
    return x,x*2
"#,
    );
    fs
}
#[test]
fn rejects_bad_graphs() {
    for s in [
        "let x = missing",
        "let a = b let b = a",
        "external root: { x:int } let t = root extend { y=plus(t.z,1) z=plus(t.y,1) }",
        "external root: { x:int } let t = root extend { y=plus(t.x,other.x) } external other: {x:int}",
        "external root: { x:int } let t = root extend { y=plus(t.x,true) }",
        "external root: { x:int } let t = root extend { y=plus(x,1) }",
        "let x = [1] let x = [2]",
        "let x = [1] let y = [true] let z = [...x,...y]",
        "type User {id:int} let x=User",
        "external t:Missing",
        "external root: { x:int } let t = root extend { (y,z)=twice(t.x) } let s = t extend { x=plus(t.y,3)}",
        "let t = [1] let z = t[Missing]",
        "external root: { x:int } let t = root extend { temp y=plus(t.x,1) } let z=sql`SELECT y FROM ${t}`",
    ] {
        assert!(Frontend::new(no_sql).compile(&repo(s)).is_err(), "{s}");
    }
}
#[test]
fn closure_and_identity() {
    let graph = |a: &str, b: &str| {
        let src = format!("let {a}=[1,2] let out={a} extend {{ {b}=plus(out.value,1) z=plus(out.{b},2) }}");
        let tl_graph::Compilation { graph: g, names: m } =
            Frontend::new(no_sql).compile(&repo(&src)).unwrap();
        assert_eq!(g.nodes.len(), 3);
        assert!(!serde_json::to_string(&g).unwrap().contains(a));
        m.tables["a.tlane:out"].columns["z"].clone()
    };
    assert_eq!(graph("first_input", "before"), graph("second_input", "after"));
}
#[test]
fn separate_namespaces_and_all_files() {
    let mut frontend = Frontend::new(no_sql);
    let mut v = repo("let t=[1]");
    v.add("b.tlane", "let t=[1]");
    let tl_graph::Compilation { graph: g, names: m } = frontend.compile(&v).unwrap();
    assert_eq!(g.nodes.len(), 1);
    assert_eq!(m.tables.len(), 2);
    v.add("bad.tlane", "let w=t");
    assert!(frontend.compile(&v).is_err());
    v.add("bad.tlane", "import \"a.tlane\" as a let w=a.t");
    assert!(frontend.compile(&v).is_ok());
}
#[test]
fn stored_dominates_ephemeral_in_both_orders() {
    for defs in ["temp let t=[1] let u=[1]", "let u=[1] temp let t=[1]"] {
        let tl_graph::Compilation { graph: g, names: m } =
            Frontend::new(no_sql).compile(&repo(defs)).unwrap();
        assert!(m.tables["a.tlane:t"].ephemeral);
        assert_eq!(g.nodes.len(), 1);
        assert_eq!(g.nodes.values().next().unwrap().persist, PersistMode::Stored);
    }
}
#[test]
fn explicit_row_domains_and_group_keys() {
    let mut frontend = Frontend::new(no_sql);
    for s in [
        "let a=[1,2] let b=[2,3] let bad=plus(a.value,b.value)",
        "let a=[1] let t=total(a.value group by a.missing)",
        "let a=[1] let t=total(a.value group all,extra=true)",
    ] {
        assert!(frontend.compile(&repo(s)).is_err(), "{s}");
    }
    let tl_graph::Compilation { graph: g, names: m } =
        frontend.compile(&repo("let a=[{k:1}] let b=a let t=total(b.k group by b.k)")).unwrap();
    assert_eq!(m.tables["a.tlane:a"].row, m.tables["a.tlane:b"].row);
    assert!(g.nodes[&m.tables["a.tlane:t"].row.node].inputs.contains_key("group:0.by:0"));
}

#[test]
fn scalar_tables_and_explicit_value_projections_agree() {
    let mut frontend = Frontend::new(no_sql);
    for expr in ["plus(rows,1)", "plus(x=rows,y=1)", "plus(1,rows)", "total(rows group all)"] {
        let projected = expr.replace("rows", "rows.value");
        let map =
            frontend.compile(&repo(&format!("let rows=[1,2] let a={expr} let b={projected}"))).unwrap().names;
        assert_eq!(map.tables["a.tlane:a"].row, map.tables["a.tlane:b"].row);
    }
    let invalid = repo("let rows=[{a:1,b:2}] let wrong=plus(rows,1)");
    assert!(frontend.compile(&invalid).unwrap_err().to_string().contains("qualify the column"));
}

#[test]
fn only_global_reductions_can_broadcast_to_other_row_domains() {
    let mut frontend = Frontend::new(no_sql);
    for group in ["group by rows.k", ", @batch=2"] {
        let input = format!("let rows=[{{k:1,value:2}},{{k:2,value:3}}] let sums=total(rows.value {group})");
        for bad in [
            "plus(rows.value,sums.value)",
            "plus(sums.value,rows.value)",
            "rows extend { n=plus(sums.value,1)}",
        ] {
            let err = frontend.compile(&repo(&format!("{input} let wrong={bad}"))).unwrap_err();
            assert!(err.to_string().contains("unrelated row domains"), "{group}: {bad}: {err}");
        }
        let src = format!(
            "{input} let all=total(rows.value group all) let local=plus(all.value,sums.value) let out=rows extend {{ n=plus(rows.value,all.value)}}"
        );
        let tl_graph::Compilation { graph: g, names: m } = frontend.compile(&repo(&src)).unwrap();
        let local = &g.nodes[&m.tables["a.tlane:local"].row.node];
        assert_eq!(local.inputs["row"], m.tables["a.tlane:sums"].row);
    }
}

#[test]
fn external_roots_are_explicit_and_extensions_are_local() {
    let source = r#"
        type User { key id:str amount:int }
        let derived = orders extend {
            temp adjusted = plus(derived.amount,1)
            (left,right) = twice(derived.adjusted)
        } extend { final_score:int = plus(derived.right,1) }
        external users: User
        external orders: {key id:str amount:int}
        tune orders { disk_cache="pin" }
    "#;
    let mut fs = repo(source);
    for (name, data) in tl_lang::generate(&fs).unwrap() {
        fs.add(&name, data);
    }
    let tl_graph::Compilation { graph, names: map } = Frontend::new(no_sql).compile(&fs).unwrap();
    let orders = &map.tables["a.tlane:orders"];
    let derived = &map.tables["a.tlane:derived"];
    let users = &map.tables["a.tlane:users"];
    assert_eq!(users.schema, orders.schema);
    assert_ne!(users.row, orders.row);
    assert_eq!(graph.nodes[&orders.row.node].hints["disk_cache"], "pin");
    assert_eq!(orders.row, derived.row);
    assert_eq!(orders.schema.len(), 2);
    assert_eq!(derived.schema.len(), 6);
    assert!(derived.temp.contains("adjusted"));
    assert_eq!(derived.columns["right"].port.as_deref(), Some("1"));
    assert_eq!(graph.nodes[&derived.columns["final_score"].node].inputs["pos:0"], derived.columns["right"]);
}

#[test]
fn postfix_extend_works_for_every_table_source() {
    use tl_core::Map;
    use tl_graph::{OpKind, Schema};
    let mut fs = repo(
        r#"
        type MetricRecord { amount:int }
        type Other { amount:int }
        from "ops/split.py" import train
        external rows: MetricRecord
        let a = rows extend { extra=plus(rows.amount,1) }
        let b = plus(rows.amount,1) extend { extra=plus(b.value,2) }
        let c = sql`SELECT amount FROM ${rows}` extend { extra=plus(c.amount,3) }
        let d = [...rows,...rows] extend { extra=plus(d.amount,4) }
        let (metrics: MetricRecord, other: Other) = train(rows)
        let e = metrics extend { extra=plus(e.amount,5) }
        let f = [{amount:1}] extend { extra=plus(f.amount,6) }
        let g = rows@main extend { extra=plus(g.amount,7) }
        fn identity(t) { return t }
        let h = identity(rows) extend { extra=plus(h.amount,8) }
        fn add(t) { return t extend { extra=plus(t.amount,9) } }
        let i = add(rows)
        let j = loop(max_iters=1) { let batch=rows return batch } extend { extra=plus(j.amount,10) }
    "#,
    );
    fs.add("ops/split.py","from typing import Iterator\nfrom ._types import MetricRecord, Other\ndef train(x:MetricRecord)->Iterator[MetricRecord | Other]: yield x");
    for (name, data) in tl_lang::generate(&fs).unwrap() {
        fs.add(&name, data);
    }
    let tl_graph::Compilation { graph, names: map } =
        Frontend::new(|_: &str, inputs: &Map<String, Schema>| Ok(inputs["$in0"].clone()))
            .compile(&fs)
            .unwrap();
    for n in 'a'..='j' {
        let table = &map.tables[&format!("a.tlane:{n}")];
        assert_eq!(table.schema.len(), 2, "{n}");
        let column = &graph.nodes[&table.columns["extra"].node];
        assert_eq!(column.inputs["row"], table.row, "{n}");
    }
    assert!(matches!(graph.nodes[&map.tables["a.tlane:d"].row.node].kind, OpKind::Union));
    assert_eq!(map.tables["a.tlane:e"].row.port.as_deref(), Some("MetricRecord"));
}

#[test]
fn extend_rejects_non_tables_collisions_and_invalid_columns() {
    for s in [
        "let x=twice(t) extend { n=plus(t,1) }",
        "let x=t extend { value=plus(t,1) }",
        "let x=t extend { e=plus(t,1) } extend { e=plus(t,2) }",
        "let x=t extend { wrong:str=plus(t,1) }",
        "external x: { key a:int key b:int }",
        "let x=t extend { result=total(t group all) }",
        "let x=t extend { e=plus(x.z,1) z=plus(x.e,1) }",
    ] {
        assert!(Frontend::new(no_sql).compile(&repo(&format!("let t=[1] {s}"))).is_err(), "{s}");
    }
}

#[test]
fn invocation_options_do_not_capture_function_keywords() {
    use tl_graph::{InputOrder, InvocationScope, OpKind};
    let mut fs = repo(
        r#"
        from "fn.py" import select
        let t = [{k:2,n:3}]
        let out = select(t.n, key="x", order=1, count=2, batch=9, ranks=3 group by t.k,
            @key="value", @batch=4, @order="ready")
    "#,
    );
    fs.add(
        "fn.py",
        "def select(rows:list[int],key:str,order:int,count:int,batch:int,ranks:int)->list[int]: return rows",
    );
    let tl_graph::Compilation { graph: g, names: m } = Frontend::new(no_sql).compile(&fs).unwrap();
    let OpKind::Compute { call, .. } = &g.nodes[&m.tables["a.tlane:out"].row.node].kind else { panic!() };
    assert_eq!(call.args.len(), 6);
    for name in ["key", "order", "count", "batch", "ranks"] {
        assert!(call.args.contains_key(&format!("kw:{name}")));
    }
    assert_eq!(call.scope, InvocationScope::Window { keys: 1, count: 4 });
    assert_eq!(call.key, ["value"]);
    assert_eq!(call.order, InputOrder::Ready);
}
