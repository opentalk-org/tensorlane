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
        assert!(!m.tables["a.tlane:u"].ephemeral);
        assert_eq!(g.nodes.len(), 1);
        assert_eq!(g.nodes.values().next().unwrap().persist, PersistMode::Auto);
    }
    for defs in ["temp let t=[1] store let u=[1]", "store let u=[1] temp let t=[1]"] {
        let tl_graph::Compilation { graph: g, names: m } =
            Frontend::new(no_sql).compile(&repo(defs)).unwrap();
        assert!(m.tables["a.tlane:t"].ephemeral);
        assert!(!m.tables["a.tlane:u"].ephemeral);
        assert_eq!(g.nodes.len(), 1);
        let node = g.nodes.values().next().unwrap();
        assert_eq!(node.persist, PersistMode::Stored);
        assert_eq!(node.hints.get("persist").map(String::as_str), Some("store"));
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
        tune orders { persist="disk" }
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
    assert_eq!(graph.nodes[&users.row.node].persist, PersistMode::Stored);
    assert_eq!(graph.nodes[&orders.row.node].persist, PersistMode::Disk);
    assert_eq!(graph.nodes[&orders.row.node].hints["persist"], "disk");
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
        // A row-local column over a spread is the spread of one call per writer.
        let (call, row) = match n {
            'd' => (&graph.nodes[&column.inputs["0"].node], &map.tables["a.tlane:rows"].row),
            _ => (column, &table.row),
        };
        assert_eq!(&call.inputs["row"], row, "{n}");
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

#[test]
fn extension_values_select_their_own_column_on_every_port() {
    let source = repo(
        "let raw=[1,2,3]
        let t=raw extend { y=plus(raw.value,1) (p,q)=twice(t.y) }
        let out=plus(t.p,t.q)
        let view=sql`SELECT y,p,q FROM ${t}`",
    );
    fn fields(
        _: &str,
        schemas: &tl_core::Map<String, tl_graph::Schema>,
    ) -> tl_core::Result<tl_graph::Schema> {
        Ok(schemas["$in0"][1..].to_vec())
    }
    let built = Frontend::new(fields).compile(&source).unwrap();
    let t = &built.names.tables["a.tlane:t"];
    let node = |key: &str| &built.graph.nodes[&built.names.tables[key].row.node];
    let view = node("a.tlane:view");
    let out = node("a.tlane:out");
    for (i, key) in ["y", "p", "q"].iter().enumerate() {
        let input = &t.columns[*key];
        assert_eq!(input.column, Some(0), "extension {key} treated as a row count");
        assert_eq!(input, &view.inputs[&format!("$in0.{i}")]);
    }
    assert_eq!(t.columns["p"].port.as_deref(), Some("0"));
    assert_eq!(t.columns["q"].port.as_deref(), Some("1"));
    assert_eq!(out.inputs["pos:0"], t.columns["p"]);
    assert_eq!(out.inputs["pos:1"], t.columns["q"]);
    assert_eq!(out.inputs["row"], t.row);
}

#[test]
fn both_argument_orders_follow_the_most_selective_domain() {
    fn fields(
        _: &str,
        schemas: &tl_core::Map<String, tl_graph::Schema>,
    ) -> tl_core::Result<tl_graph::Schema> {
        Ok(schemas["$in0"].clone())
    }
    let prefix = "let raw=[1,2,3] let picked=sql`SELECT value FROM ${raw} WHERE value>1`";
    for args in ["picked.value,raw.value", "raw.value,picked.value"] {
        let fs = repo(&format!("{prefix} let out=plus({args})"));
        let built = Frontend::new(fields).compile(&fs).unwrap_or_else(|e| panic!("{args}: {e}"));
        let result = &built.graph.nodes[&built.names.tables["a.tlane:out"].row.node];
        assert_eq!(result.inputs["row"], built.names.tables["a.tlane:picked"].row);
    }
    for source in [
        "let other=[1,2,3]",
        "let other=sql`SELECT value FROM ${raw} WHERE value<3`",
        "let other=sql`SELECT value FROM ${raw} LIMIT 1`",
    ] {
        for args in ["picked.value,other.value", "other.value,picked.value"] {
            let fs = repo(&format!("{prefix} {source} let out=plus({args})"));
            let e = Frontend::new(fields).compile(&fs).unwrap_err();
            assert!(e.to_string().contains("unrelated row domains"), "{e}");
        }
    }
    let fs = repo(&format!("{prefix} let derived=raw extend {{ y=plus(picked.value,raw.value) }}"));
    assert!(Frontend::new(fields).compile(&fs).is_err(), "an extension changed the base domain");
}

#[test]
fn views_preserve_original_edges_and_ignore_column_presentation() -> tl_core::Result<()> {
    let mut source = repo(
        "external raw:{key id:int x:int note:str}
         let one = raw pick {x}
         let ordered = raw pick {x,id}
         let other = raw omit {note}
         let out = plus(ordered.x,ordered.id)
         let same = plus(one.x,other.id)
         let typed: Pair = ordered
         type Pair {x:int id:int}",
    );
    for (name, data) in tl_lang::generate(&source)? {
        source.add(&name, data);
    }
    let c = Frontend::new(no_sql).compile(&source)?;
    let table = |name| &c.names.tables[&format!("a.tlane:{name}")];
    let raw = table("raw");
    assert_eq!(c.graph.nodes.len(), 2);
    for (name, wanted) in [
        ("one", &["x"][..]),
        ("ordered", &["x", "id"][..]),
        ("other", &["id", "x"][..]),
        ("typed", &["x", "id"][..]),
    ] {
        let t = table(name);
        assert!(t.schema.iter().map(|f| f.name.as_str()).eq(wanted.iter().copied()));
        assert_eq!(t.row, raw.row);
        assert_eq!(t.columns.len(), wanted.len());
        for &field in wanted {
            assert_eq!(t.columns[field], raw.columns[field]);
        }
    }
    assert_eq!(table("out").row, table("same").row);
    Ok(())
}

#[test]
fn projected_extensions_keep_dependencies_and_hide_discarded_inputs() -> tl_core::Result<()> {
    let source = repo(
        "external raw:{id:int x:int}
         let v=raw pick {id} extend { y=plus(v.z,raw.x) z=plus(v.id,raw.x) }
                   omit {id,z} extend { id=plus(v.y,raw.id) }
         let archived=v@old pick {id}
         let out=plus(raw.id,v.id)",
    );
    let c = Frontend::new(no_sql).compile(&source)?;
    let t = &c.names.tables["a.tlane:v"];
    assert_eq!(t.schema.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["y", "id"]);
    assert!(!t.columns.contains_key("z"));
    assert_eq!(c.names.tables["a.tlane:archived"].columns.len(), 1);
    Ok(())
}

#[test]
fn projections_reject_invisible_and_invalid_fields() {
    for s in [
        "let t = raw pick {id} omit {x}",
        "let t = raw omit {id,x}",
        "let t = raw extend {temp y=plus(raw.x,1)} let u=[...t] pick {y}",
        "let t = raw omit {x} extend { y=plus(t.x,1) }",
        "let t = raw pick {id} let u = plus(t.x,1)",
        "type Pair {id:int x:int} let t:Pair=raw pick {x,id}",
        "let t = raw pick {id} extend { id=plus(raw.x,1) }",
        "let t = raw pick {x} extend { y=plus(t.z,1) z=plus(t.y,1) } omit {z}",
    ] {
        let mut source = repo(&format!("external raw:{{id:int x:int}} {s}"));
        for (name, data) in tl_lang::generate(&source).unwrap() {
            source.add(&name, data);
        }
        assert!(Frontend::new(no_sql).compile(&source).is_err(), "{s}");
    }
}
