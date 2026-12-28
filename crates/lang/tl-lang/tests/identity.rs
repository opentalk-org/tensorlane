//! Actor declarations own state. Calls own transitions, even for equal inputs.
mod fixtures;

use tl_core::Result;
use tl_graph::{ActorId, Compilation, DesiredGraph, OpKind, OpNode};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const OPS: &str = r#"
class Counter:
    def __init__(self, base: int) -> None:
        self.total = base
    def __call__(self, amount: int) -> int:
        self.total += amount
        return self.total

def double(amount: int) -> int:
    return 2 * amount
"#;

fn compile(source: &str) -> Result<Compilation> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", OPS);
    repo.add("main.tlane", format!("from \"ops.py\" import Counter, double\nlet rows=[2,3]\n{source}"));
    Frontend::new(fixtures::no_sql).compile(&repo)
}

fn node<'a>(c: &'a Compilation, name: &str) -> &'a OpNode {
    &c.graph.nodes[&c.names.tables[&format!("main.tlane:{name}")].row.node]
}

fn actor(call: &OpNode) -> &ActorId {
    let [id] = call.actors.as_slice() else { panic!("expected exactly one actor per call") };
    id
}

#[test]
fn equal_constructors_create_distinct_instances() -> Result<()> {
    for modifier in ["", "deterministic"] {
        let c = compile(&format!(
            "{modifier} actor a=Counter(base=7)
             {modifier} actor b=Counter(base=7)
             let left=a(rows) let right=b(rows)"
        ))?;
        let (left, right) = (node(&c, "left"), node(&c, "right"));
        assert_ne!(actor(left), actor(right), "two {modifier} actor declarations share state");
        assert_ne!(left.id, right.id);
        assert_eq!(c.graph.actors.len(), 2);
        for id in [actor(left), actor(right)] {
            assert_eq!(c.graph.actors[id].deterministic, !modifier.is_empty());
        }
    }
    Ok(())
}

#[test]
fn repeated_calls_are_distinct_but_referencing_a_result_does_not_call_again() -> Result<()> {
    for modifier in ["", "deterministic"] {
        let c = compile(&format!(
            "{modifier} actor counter=Counter(base=7)
             let first=counter(rows) let second=counter(rows) let alias=first
             let x=double(first) let y=double(alias) let z=double(second)"
        ))?;
        let (first, second) = (node(&c, "first"), node(&c, "second"));
        assert_eq!(actor(first), actor(second));
        assert!(first.actor_parent().is_none());
        assert_eq!(second.actor_parent(), Some(&first.id));
        assert_ne!(first.id, second.id, "distinct {modifier} state transitions collapsed");
        assert_eq!(first.id, node(&c, "alias").id);
        assert_eq!(node(&c, "x").id, node(&c, "y").id);
        assert_ne!(node(&c, "x").id, node(&c, "z").id);
    }
    Ok(())
}

#[test]
fn module_aliases_refer_to_the_same_declaration() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", OPS);
    let module = r#"from "ops.py" import Counter
        actor counter = Counter(base=7)"#;
    repo.add("one.tlane", module);
    repo.add("two.tlane", module);
    repo.add(
        "main.tlane",
        r#"import "one.tlane" as a
        import "one.tlane" as alias
        import "two.tlane" as b
        let rows=[2,3]
        let first=a.counter(rows)
        let second=alias.counter(rows)
        let independent=b.counter(rows)"#,
    );
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let (first, second) = (node(&c, "first"), node(&c, "second"));
    assert_eq!(actor(first), actor(second));
    assert_ne!(actor(first), actor(node(&c, "independent")));
    assert_ne!(first.id, second.id);
    assert_eq!(c.graph.actors.len(), 2);
    Ok(())
}

#[test]
fn macro_expansion_recreates_local_state_and_shares_captured_state() -> Result<()> {
    let c = compile(
        "actor shared=Counter(base=7)
         fn advance(input) {
           actor local=Counter(base=7)
           return (local(input), shared(input))
         }
         let (a,b)=advance(rows)
         let (c,d)=advance(rows)",
    )?;
    let [a, b, x, y] = ["a", "b", "c", "d"].map(|name| node(&c, name));
    assert_ne!(actor(a), actor(x), "macro-local actor escaped its expansion");
    assert_ne!(actor(a), actor(b));
    assert_ne!(actor(x), actor(y));
    assert_eq!(actor(b), actor(y));
    assert_ne!(b.id, y.id);
    assert_eq!(c.graph.actors.len(), 3);
    Ok(())
}

fn loop_call(root: &OpNode) -> &OpNode {
    let OpKind::Loop { body, bindings, .. } = &root.kind else { panic!("expected loop") };
    let export = &bindings.exports["0"];
    assert!(body.nodes.contains_key(&export.row.node), "actor call escaped its iteration");
    &body.nodes[&export.row.node]
}

#[test]
fn equal_loop_local_declarations_have_separate_lifetimes() -> Result<()> {
    let step = "loop(max_iters=2) {
        actor local=Counter(base=7)
        let result=local(rows)
        return result
    }";
    let c = compile(&format!("let first={step} let second={step}"))?;
    let (first, second) = (node(&c, "first"), node(&c, "second"));
    assert_ne!(actor(loop_call(first)), actor(loop_call(second)));
    assert_ne!(first.id, second.id);
    Ok(())
}

#[test]
fn macro_inside_loop_keeps_the_call_inside_the_body() -> Result<()> {
    let c = compile(
        "fn advance(input) { actor local=Counter(base=7) return local(input) }
         let outside=advance(rows)
         let series=loop(max_iters=2) { let result=advance(rows) return result }",
    )?;
    let call = loop_call(node(&c, "series"));
    assert_ne!(actor(call), actor(node(&c, "outside")));
    assert!(!c.graph.nodes.contains_key(&call.id));
    Ok(())
}

#[test]
fn actor_and_call_ids_exclude_display_names_and_layout() -> Result<()> {
    let source = "let unrelated=[8]
        actor tally_actor=Counter(base=7)
        let first_call=tally_actor(rows)
        let second_call=tally_actor(rows)";
    let renamed = source
        .replace("unrelated", "new_name")
        .replace("tally_actor", "renamed_actor")
        .replace("first_call", "result")
        .replace("second_call", "other");
    let original = compile(source)?;
    let changed = compile(&format!("// comment\n{}", tl_syntax::format(&renamed)?))?;
    for (before, after) in [("first_call", "result"), ("second_call", "other")] {
        assert_eq!(actor(node(&original, before)), actor(node(&changed, after)));
        assert_eq!(node(&original, before).id, node(&changed, after).id);
    }
    let encoded = serde_json::to_string(&changed.graph).unwrap();
    assert!(!encoded.contains("renamed_actor"));
    let decoded: DesiredGraph = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded.actors.len(), 1);
    for name in ["result", "other"] {
        let call = node(&changed, name);
        assert_eq!(actor(&decoded.nodes[&call.id]), actor(call));
        assert!(decoded.actors.contains_key(actor(call)));
    }
    Ok(())
}

#[test]
fn forward_alias_of_a_later_transition_preserves_actor_call_order() -> Result<()> {
    for modifier in ["", "deterministic"] {
        let declaration = format!("{modifier} actor running=Counter(base=7)");
        let calls = "let first=running(rows) let second=running(rows)";
        let original = compile(&format!("{declaration} {calls} let alias=second"))?;
        let moved = compile(&format!("{declaration} let alias=second {calls}"))?;
        for graph in [&original, &moved] {
            let (first, second) = (node(graph, "first"), node(graph, "second"));
            assert_eq!(actor(first), actor(second));
            assert_ne!(first.id, second.id);
            assert_eq!(node(graph, "alias").id, second.id);
        }
        for name in ["first", "second"] {
            assert_eq!(node(&original, name).id, node(&moved, name).id, "alias reordered {name}");
        }
    }
    Ok(())
}

#[test]
fn forward_alias_cannot_swap_equal_actor_instances() -> Result<()> {
    let source = "actor a=Counter(base=7) actor b=Counter(base=7)
                  let left=a(rows) let right=b(rows)";
    let original = compile(&format!("{source} let alias=right"))?;
    let moved = compile(&format!("let alias=right {source}"))?;
    for graph in [&original, &moved] {
        assert_ne!(actor(node(graph, "left")), actor(node(graph, "right")));
        assert_eq!(node(graph, "alias").id, node(graph, "right").id);
    }
    for name in ["left", "right"] {
        assert_eq!(actor(node(&original, name)), actor(node(&moved, name)), "alias changed {name} state");
        assert_eq!(node(&original, name).id, node(&moved, name).id);
    }
    Ok(())
}

#[test]
fn forward_alias_in_loop_preserves_declared_transitions() -> Result<()> {
    let calls = "let first=running(rows) let second=running(rows)";
    let transitions = |body: &str| -> Result<_> {
        let c = compile(&format!(
            "let series=loop(max_iters=2) {{
               actor running=Counter(base=7)
               {body}
               return (first,second,alias)
             }}"
        ))?;
        let OpKind::Loop { body, bindings, .. } = &node(&c, "series").kind else { panic!("expected loop") };
        // Changing declaration order can move the export slots. Compare the
        // actual state transitions behind each source binding.
        let [first, second, alias] = ["first", "second", "alias"].map(|name| {
            let port = c.names.tables[&format!("main.tlane:series.{name}")].row.port.as_ref().unwrap();
            let id = bindings.exports[port].row.node.clone();
            assert!(body.nodes.contains_key(&id));
            id
        });
        assert_ne!(first, second);
        assert_eq!(alias, second);
        Ok((first, second))
    };
    let original = transitions(&format!("{calls} let alias=second"))?;
    let moved = transitions(&format!("let alias=second {calls}"))?;
    assert_eq!(original, moved, "loop alias reordered actor calls");
    Ok(())
}

#[test]
fn swapping_macro_tuple_exports_preserves_declared_transitions() -> Result<()> {
    for modifier in ["", "deterministic"] {
        let transitions = |returned: &str, targets: &str| -> Result<_> {
            let c = compile(&format!(
                "fn advance(input) {{
                   {modifier} actor running=Counter(base=7)
                   let first=running(input)
                   let second=running(input)
                   return ({returned})
                 }}
                 let ({targets})=advance(rows)"
            ))?;
            let [first, second] = ["a", "b"].map(|name| node(&c, name));
            assert_eq!(actor(first), actor(second));
            assert_ne!(first.id, second.id);
            Ok((actor(first).clone(), first.id.clone(), second.id.clone()))
        };
        let original = transitions("first,second", "a,b")?;
        let swapped = transitions("second,first", "b,a")?;
        assert_eq!(original, swapped, "return order changed {modifier} actor transitions");
    }
    Ok(())
}

#[test]
fn forward_reader_of_an_attached_column_preserves_declared_transitions() -> Result<()> {
    for modifier in ["", "deterministic"] {
        let transitions = |columns: &str| -> Result<_> {
            let c = compile(&format!(
                "{modifier} actor running=Counter(base=7)
                 let r=rows extend {{ {columns} }}"
            ))?;
            let columns = &c.names.tables["main.tlane:r"].columns;
            let [first, second, after] =
                ["first", "second", "after"].map(|field| &c.graph.nodes[&columns[field].node]);
            assert_eq!(actor(first), actor(second));
            assert_ne!(first.id, second.id);
            assert_eq!(after.inputs["pos:0"], columns["second"]);
            Ok((first.id.clone(), second.id.clone(), after.id.clone()))
        };
        let calls = "first=running(rows) second=running(rows)";
        let observer = "after=double(r.second)";
        let original = transitions(&format!("{calls} {observer}"))?;
        let moved = transitions(&format!("{observer} {calls}"))?;
        assert_eq!(original, moved, "forward column reader reordered {modifier} transitions");
    }
    Ok(())
}

#[test]
fn grouping_column_reader_preserves_declared_transitions() -> Result<()> {
    for clause in ["group by labelled.k", "cogroup by labelled.k==other.id"] {
        let transitions = |bindings: &str| -> Result<_> {
            let mut repo = InMemoryVfs::default();
            repo.add("ops.py", OPS);
            repo.add("sums.py","def total(xs:list[int])->int: return sum(xs)\ndef joint(xs:list[int],ys:list[int])->int: return sum(xs)+sum(ys)");
            repo.add(
                "main.tlane",
                format!(
                    r#"
                from "ops.py" import Counter
                from "sums.py" import total,joint
                let rows=[2,3]
                external other:{{id:int}}
                actor running=Counter(base=7)
                {bindings}"#
                ),
            );
            let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
            let first = node(&c, "first");
            let key = &c.names.tables["main.tlane:labelled"].columns["k"];
            let second = &c.graph.nodes[&key.node];
            assert_eq!(actor(first), actor(second));
            assert_ne!(first.id, second.id);
            let sum = node(&c, "sum");
            assert_eq!(&sum.inputs["group:0.by:0"], key);
            Ok((first.id.clone(), second.id.clone(), sum.id.clone()))
        };
        let calls = "let first=running(rows) let labelled=rows extend { k=running(rows) }";
        let arguments = if clause.starts_with("cogroup") { "joint(rows,other.id" } else { "total(rows" };
        let reader = format!("let sum={arguments} {clause})");
        let original = transitions(&format!("{calls} {reader}"))?;
        let moved = transitions(&format!("{reader} {calls}"))?;
        assert_eq!(original, moved, "{clause} reader reordered actor transitions");
    }
    Ok(())
}

#[test]
fn returning_to_an_outer_actor_never_leaves_a_dangling_inner_node() -> Result<()> {
    let c = compile(
        "actor shared=Counter(base=1)
        let first=shared(rows)
        let series=loop(max_iters=2) { let step=shared(rows) return step }
        let next=shared(series)",
    )?;
    let boundary = node(&c, "series");
    assert_eq!(node(&c, "next").actor_parent(), Some(&boundary.id));
    assert_eq!(loop_call(boundary).actor_parent(), Some(&node(&c, "first").id));
    Ok(())
}

#[test]
fn actor_method_only_class_has_no_table_signature() -> Result<()> {
    let source = OPS.replace("__call__", "add");
    let inspect = |definition: &str| {
        let mut repo = InMemoryVfs::default();
        repo.add("ops.py", source.clone());
        repo.add("main.tlane", format!("from \"ops.py\" import Counter\n{definition}"));
        Frontend::new(fixtures::no_sql).compile(&repo)
    };
    let actors = inspect("actor first=Counter(7) actor second=Counter(7)")?;
    assert_eq!(actors.graph.actors.len(), 2);
    assert!(actors.graph.nodes.is_empty());
    assert!(actors.names.tables.is_empty());
    assert_ne!(actors.names.actors["main.tlane:first"], actors.names.actors["main.tlane:second"]);
    for binding in ["actor a=Counter(7) let invalid=a()", "op a=Counter(7)", "let invalid=Counter(7)"] {
        assert!(inspect(binding).unwrap_err().to_string().contains("has no __call__"));
    }
    assert!(inspect("actor bad=Counter()").unwrap_err().to_string().contains("missing argument"));
    Ok(())
}

#[test]
fn physical_vector_actor_calls_keep_the_serial_identity() -> Result<()> {
    let at = |width: u32| {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "ops.py",
            "class Running:\n    def __init__(self, base: int) -> None:\n        self.total = base\n\
             \x20   def __call__(self, xs: list[int]) -> list[int]:\n        out = []\n\
             \x20       for x in xs:\n            self.total += x\n            out.append(self.total)\n\
             \x20       return out\n",
        );
        let main =
            String::from("from \"ops.py\" import Running\nactor running=Running(base=1)\nlet rows=[2,3,4]\n");
        repo.add("main.tlane", main + &format!("let out=running(rows.value, @batch<={width})"));
        Frontend::new(fixtures::no_sql).compile(&repo)
    };
    let (narrow, wide) = (at(1)?, at(2)?);
    let (a, b) = (node(&narrow, "out"), node(&wide, "out"));
    assert_eq!(a.id, b.id, "vector width changed the transition identity");
    assert!(a.scalar_actor() && b.scalar_actor(), "a vectorized actor call lost its serial journal");
    assert_eq!(b.hints.get("batch").map(String::as_str), Some("2"));
    Ok(())
}
