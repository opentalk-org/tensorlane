//! A row-local call over a spread compiles to one call per writer, so a
//! writer's work never depends on which other writers the spread names.
use tl_core::{Map, Result, Set};
use tl_graph::{Compilation, NodeId, OpKind, OpNode, Schema};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const OPS: &str = r#"
from typing import Iterator
class Counter:
    def __init__(self) -> None:
        self.n = 0
    def __call__(self, x: int) -> int:
        self.n += x
        return self.n
def plus(x: int, y: int) -> int:
    return x + y
def halve(x: float) -> float:
    return x / 2
def words(x: int) -> list[int]:
    return [x, x]
def total(items: Iterator[int]) -> int:
    return sum(items)
def keyed(x: int, token: str) -> int:
    return x
def pair(x: int) -> tuple[int, int]:
    return x, x
"#;

fn compile_in(source: &str, modules: &[&str]) -> Result<Compilation> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        format!(
            "from \"o.py\" import plus, halve, words, total, keyed, pair, Counter
             external a: {{x:int}} external b: {{x:int}} external c: {{x:int}} external f: {{x:float}}
             {source}"
        ),
    );
    for name in modules {
        repo.add(&format!("takes/{name}.tlane"), "external rows: {x:int}");
    }
    repo.add("o.py", OPS);
    Frontend::new(|_: &str, inputs: &Map<String, Schema>| Ok(inputs["$in0"].clone())).compile(&repo)
}

fn compile(source: &str) -> Result<Compilation> {
    compile_in(source, &[])
}

fn node<'a>(c: &'a Compilation, table: &str, column: Option<&str>) -> &'a OpNode {
    let table = &c.names.tables[&format!("main.tlane:{table}")];
    &c.graph.nodes[&column.map_or(&table.row, |name| &table.columns[name]).node]
}

/// The call node of each writer of a distributed result, in spread order.
fn calls(c: &Compilation, table: &str, column: Option<&str>) -> Vec<NodeId> {
    let spread = node(c, table, column);
    assert!(matches!(spread.kind, OpKind::Union), "{table} is not distributed");
    let writers = spread.inputs.values().filter(|r| r.column.is_none()).count();
    (0..writers)
        .map(|i| {
            let call = &c.graph.nodes[&spread.inputs[&i.to_string()].node];
            assert!(matches!(call.kind, OpKind::Compute { .. }));
            assert_eq!(spread.inputs[&format!("{i}.0")].node, call.id);
            call.id.clone()
        })
        .collect()
}

#[test]
fn each_writer_keeps_the_call_it_has_without_the_spread() -> Result<()> {
    let alone = compile("let sa = plus(a.x, 1) let sb = plus(b.x, 1) let sc = plus(c.x, 1)")?;
    let [sa, sb, sc] = ["sa", "sb", "sc"].map(|name| node(&alone, name, None).id.clone());
    for (spread, expected) in [
        ("[...a, ...b]", vec![&sa, &sb]),
        ("[...a, ...b, ...c]", vec![&sa, &sb, &sc]),
        ("[...c, ...a, ...b]", vec![&sc, &sa, &sb]),
        ("[...b, ...a]", vec![&sb, &sa]),
        ("[...a, ...b, ...a]", vec![&sa, &sb, &sa]),
    ] {
        let c = compile(&format!(
            "let u = {spread} let out = plus(u.x, 1) let ext = u extend {{ score = plus(ext.x, 1) }}"
        ))?;
        assert_eq!(calls(&c, "out", None).iter().collect::<Vec<_>>(), expected, "{spread}");
        assert_eq!(calls(&c, "ext", Some("score")).iter().collect::<Vec<_>>(), expected, "{spread}");
        // The extended table keeps the spread's rows.
        assert_eq!(node(&c, "ext", None).id, node(&c, "u", None).id);
    }
    Ok(())
}

#[test]
fn a_glob_writer_that_sorts_first_leaves_later_writers_alone() -> Result<()> {
    let source = "import \"takes/*.tlane\" as takes let u = [...takes.*.rows] let out = plus(u.x, 1)";
    let before = compile_in(source, &["b", "c"])?;
    let after = compile_in(source, &["a", "b", "c"])?;
    let (old, new) = (calls(&before, "out", None), calls(&after, "out", None));
    assert_eq!((old.len(), new.len()), (2, 3));
    assert_eq!(new[1..], old[..]);
    assert_ne!(node(&before, "out", None).id, node(&after, "out", None).id);
    Ok(())
}

#[test]
fn chained_row_calls_stay_per_writer() -> Result<()> {
    let alone = compile("let e = a extend { s = plus(e.x, 1) t = plus(e.s, 2) } let w = words(e.t)")?;
    let c = compile(
        "let u = [...a, ...b]
         let ext = u extend { s = plus(ext.x, 1) t = plus(ext.s, 2) }
         let w = words(ext.t)
         let mixed = plus(u.x, ext.t)",
    )?;
    assert_eq!(calls(&c, "ext", Some("t"))[0], node(&alone, "e", Some("t")).id);
    assert_eq!(calls(&c, "w", None)[0], node(&alone, "w", None).id);
    // Columns of two spreads over the same writers still pair per writer.
    let mixed = calls(&c, "mixed", None);
    let first = &c.graph.nodes[&mixed[0]];
    assert_eq!(first.inputs["pos:1"].node, calls(&c, "ext", Some("t"))[0]);
    assert_eq!(first.inputs["pos:0"].node, node(&c, "a", None).id);
    Ok(())
}

#[test]
fn calls_that_observe_more_than_their_row_read_the_spread() -> Result<()> {
    let c = compile(
        r#"actor counter = Counter()
           let token = secret("TOKEN")
           let u = [...a, ...b]
           let sum = total(u.x group all)
           let ready = plus(u.x, 1, @order="ready")
           let counted = counter(u.x)
           let secret_reader = keyed(u.x, token)
           let (left, right) = pair(u.x)
           let keyed_rows = words(u.x, @key="value")"#,
    )?;
    let spreads: Set<_> = ["u"].into_iter().map(|name| node(&c, name, None).id.clone()).collect();
    for name in ["sum", "ready", "counted", "secret_reader", "left", "keyed_rows"] {
        let call = node(&c, name, None);
        assert!(matches!(call.kind, OpKind::Compute { .. }), "{name}");
        let driver = call.inputs.get("row").or_else(|| call.inputs.get("group:0")).unwrap();
        assert!(spreads.contains(&driver.node), "{name}");
    }
    Ok(())
}

#[test]
fn a_writer_that_needs_a_cast_or_a_null_reads_a_view_of_its_own_rows() -> Result<()> {
    // Regression: such a call read the spread, so an edit of one row reran
    // every row of every writer.
    let c = compile("let wide = [...a, ...f] let widened = halve(wide.x)")?;
    let [first, second] = calls(&c, "widened", None).try_into().unwrap();
    let [cast, stored] = [&first, &second].map(|id| &c.graph.nodes[id].inputs);
    assert_eq!(cast["row"].node, node(&c, "a", None).id);
    let view = &c.graph.nodes[&cast["pos:0"].node];
    assert!(matches!(&view.kind, OpKind::Sql(spec) if spec.aligned && spec.incremental));
    assert_eq!(view.inputs["$in0"].node, cast["row"].node);
    assert_eq!(stored["pos:0"].node, node(&c, "f", None).id);
    // Temporary values never reach a stored view, and a persistence tier
    // never changes what is computed.
    for source in [
        "temp let wide = [...a, ...f] let widened = halve(wide.x)",
        "let wide = [...a, ...f] let widened = halve(wide.x) tune wide { persist = \"temp\" }",
    ] {
        let c = compile(source)?;
        assert_eq!(calls(&c, "widened", None), [first.clone(), second.clone()], "{source}");
        assert_eq!(c.graph.nodes[&view.id].persist, tl_graph::PersistMode::Ephemeral, "{source}");
    }
    Ok(())
}

#[test]
fn tuning_reaches_the_calls_and_persistence_the_result() -> Result<()> {
    let c = compile(
        r#"let u = [...a, ...b]
           store let out = plus(u.x, 1)
           let ext = u extend { score = plus(ext.x, 2) }
           tune out { concurrency = 3 }
           tune ext.score { persist = "disk", retries = 2 }"#,
    )?;
    let out = node(&c, "out", None);
    assert_eq!(out.persist, tl_graph::PersistMode::Stored);
    assert!(!out.hints.contains_key("concurrency"));
    for id in calls(&c, "out", None) {
        assert_eq!(c.graph.nodes[&id].hints["concurrency"], "3");
    }
    assert_eq!(node(&c, "ext", Some("score")).persist, tl_graph::PersistMode::Disk);
    for id in calls(&c, "ext", Some("score")) {
        assert_eq!(c.graph.nodes[&id].hints["retries"], "2");
        assert_eq!(c.graph.nodes[&id].persist, tl_graph::PersistMode::Disk);
    }
    assert_eq!(c.names.ops["main.tlane:plus"].len(), 4);
    // A cache program on the binding reaches the calls through this map.
    assert_eq!(c.names.spreads[&out.id], calls(&c, "out", None));
    assert_eq!(c.names.spreads.len(), 2);
    Ok(())
}
