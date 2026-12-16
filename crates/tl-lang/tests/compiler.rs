use tl_graph::PersistMode;
use tl_lang::compile;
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
        "let x = { from missing }",
        "let a = { from b } let b = { from a }",
        "let t = { x:int y=plus(t.z,1) z=plus(t.y,1) }",
        "let t = { x:int y=plus(t.x,other.x) } let other = {x:int}",
        "let t = { x:int y=plus(t.x,true) }",
        "let t = { x:int y=plus(x,1) }",
        "let x = [1] let x = [2]",
        "let x = [1] let y = [true] let z = [...x,...y]",
        "let x = [1] let y = total(stream(x.value,follow=true))",
        "let t = { x:int (y,z)=twice(t.x) } let s = {from t x=plus(t.y,3)}",
        "let t = [1] let z = t[Missing]",
        "let t = { x:int temp y=plus(t.x,1) } let z=sql`SELECT y FROM ${t}`",
    ] {
        assert!(compile(&repo(s)).is_err(), "{s}");
    }
}
#[test]
fn closure_and_identity() {
    let graph = |a: &str, b: &str| {
        let src = format!("let {a}=[1,2] let out={{ from {a} {b}=plus(out.value,1) z=plus(out.{b},2) }}");
        let (g, m) = compile(&repo(&src)).unwrap();
        assert_eq!(g.nodes.len(), 3);
        assert!(!serde_json::to_string(&g).unwrap().contains(a));
        m.tables["a.tlane:out"].columns["z"].clone()
    };
    assert_eq!(graph("first_input", "before"), graph("second_input", "after"));
}
#[test]
fn separate_namespaces_and_all_files() {
    let mut v = repo("let t=[1]");
    v.add("b.tlane", "let t=[1]");
    let (g, m) = compile(&v).unwrap();
    assert_eq!(g.nodes.len(), 1);
    assert_eq!(m.tables.len(), 2);
    v.add("bad.tlane", "let w={from t}");
    assert!(compile(&v).is_err());
    v.add("bad.tlane", "import \"a.tlane\" as a let w={from a.t}");
    assert!(compile(&v).is_ok());
}
#[test]
fn stored_dominates_ephemeral_in_both_orders() {
    for defs in ["temp let t=[1] let u=[1]", "let u=[1] temp let t=[1]"] {
        let (g, m) = compile(&repo(defs)).unwrap();
        assert!(m.tables["a.tlane:t"].ephemeral);
        assert_eq!(g.nodes.len(), 1);
        assert_eq!(g.nodes.values().next().unwrap().persist, PersistMode::Stored);
    }
}
#[test]
fn explicit_row_domains_and_group_keys() {
    for s in [
        "let a=[1] let b=[2,3] let bad=plus(a.value,b.value)",
        "let a=[1] let t=total(stream(a.value,by=\"missing\"))",
        "let a=[1] let t=total(stream(a.value,ranks=2,follow=true))",
    ] {
        assert!(compile(&repo(s)).is_err(), "{s}");
    }
    let (g, m) =
        compile(&repo("let a=[1] let b=a let t=total(stream(b.value,by=\"value\",follow=true))")).unwrap();
    assert_eq!(m.tables["a.tlane:a"].row, m.tables["a.tlane:b"].row);
    assert!(g.nodes[&m.tables["a.tlane:t"].row.node].inputs.contains_key("pos:0.by"));
}

#[test]
fn scalar_maps_require_qualified_columns_but_streams_accept_single_value_tables() {
    for expr in ["plus(rows,1)", "plus(x=rows,y=1)", "plus(1,rows)"] {
        let mut vfs = repo(&format!("let rows=[1,2] let invalid={expr}"));
        let err = compile(&vfs).unwrap_err();
        assert!(err.to_string().contains("qualify the column"), "{expr}: {err}");
        vfs.add(
            "a.tlane",
            format!(
                "from \"o.py\" import plus let rows=[1,2] let valid={}",
                expr.replace("rows", "rows.value")
            ),
        );
        compile(&vfs).unwrap();
    }
    let (_, map) =
        compile(&repo("let rows=[1,2] let a=total(stream(rows)) let b=total(stream(rows.value))")).unwrap();
    assert_eq!(map.tables["a.tlane:a"].row, map.tables["a.tlane:b"].row);
}

#[test]
fn only_global_reductions_can_broadcast_to_other_row_domains() {
    for group in ["by=\"value\"", "count=2"] {
        let input = format!("let rows=[1,2,3] let sums=total(stream(rows,{group}))");
        for bad in
            ["plus(rows.value,sums.value)", "plus(sums.value,rows.value)", "{from rows n=plus(sums.value,1)}"]
        {
            let err = compile(&repo(&format!("{input} let wrong={bad}"))).unwrap_err();
            assert!(err.to_string().contains("unrelated row domains"), "{group}: {bad}: {err}");
        }
        let src = format!(
            "{input} let all=total(stream(rows)) let local=plus(all.value,sums.value) let out={{from rows n=plus(rows.value,all.value)}}"
        );
        let (g, m) = compile(&repo(&src)).unwrap();
        let local = &g.nodes[&m.tables["a.tlane:local"].row.node];
        assert_eq!(local.inputs["row"], m.tables["a.tlane:sums"].row);
    }
}
