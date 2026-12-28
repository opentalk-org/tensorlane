//! `let (a, b) = loop { ... return (x, y) }` binds a loop's explicit return
//! tuple by position, exactly like a fn's tuple return.
mod fixtures;

use serde_json::Value;
use tl_core::Result;
use tl_graph::{Compilation, OpKind, PersistMode};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const OPS: &str =
    "def largest(xs: list[int]) -> int: return max(xs)\ndef double(x: int) -> int: return 2 * x\n";
const BODY: &str = "{
  let state = [...start, ...next_val]
  let current = largest(state.value group all)
  let next_val = double(current.value)
  return (current, state)
}";

fn compile(source: &str) -> Result<Compilation> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", OPS);
    repo.add("main.tlane", format!("from \"ops.py\" import largest, double\nlet start=[5]\n{source}"));
    Frontend::new(fixtures::no_sql).compile(&repo)
}

fn error(source: &str) -> String {
    match compile(source) {
        Ok(_) => panic!("expected a compile error"),
        Err(e) => e.to_string(),
    }
}

fn table<'a>(c: &'a Compilation, name: &str) -> &'a tl_graph::PortRef {
    &c.names.tables[&format!("main.tlane:{name}")]
}

fn graph(c: &Compilation) -> Value {
    serde_json::to_value(&c.graph).unwrap()
}

#[test]
fn unpacked_names_reuse_the_body_names_and_bind_by_return_position() -> Result<()> {
    // The outer names equal the body names. The body resolves in its own scope.
    let c = compile(&format!("let (current, state) = loop(max_iters = 6) until current.value >= 20 {BODY}"))?;
    let (current, state) = (table(&c, "current"), table(&c, "state"));
    assert_eq!(current.row.node, state.row.node);
    let root = &c.graph.nodes[&current.row.node];
    assert!(matches!(root.kind, OpKind::Loop { .. }));
    // Ports follow body declaration order: state is port 0, current port 1.
    assert_eq!(state.row.port.as_deref(), Some("0"));
    assert_eq!(current.row.port.as_deref(), Some("1"));
    // Reversing the return order swaps which name receives which port.
    let swapped = BODY.replace("return (current, state)", "return (state, current)");
    let c = compile(&format!("let (first, second) = loop(max_iters = 2) {swapped}"))?;
    assert_eq!(table(&c, "first").row.port.as_deref(), Some("0"));
    assert_eq!(table(&c, "second").row.port.as_deref(), Some("1"));
    assert!(c.names.tables.keys().all(|k| !k.contains('$')), "private loop binding leaked");
    let downstream =
        compile(&format!("let (a, b) = loop(max_iters = 2) {BODY}\nlet next = double(a.value)"))?;
    assert!(downstream.names.tables.contains_key("main.tlane:next"));
    Ok(())
}

#[test]
fn surface_form_does_not_change_identity() -> Result<()> {
    let header = "let (a, b) = loop(max_iters = 3) until current.value >= 20";
    // A tune rule on any bound name means exactly a rule on the named loop.
    for tune in ["", "{ persist = \"disk\" }", "{ persist = \"temp\" }", "{ keep_checkpoints = 2 }"] {
        for prefix in ["", "temp ", "store ", "disk "] {
            let rule =
                |name: &str| if tune.is_empty() { String::new() } else { format!("tune {name} {tune}") };
            let named = compile(&format!(
                "{prefix}let rl = loop(max_iters = 3) until current.value >= 20 {BODY}\nlet a = rl.current\nlet b = rl.state\n{}",
                rule("rl")
            ))?;
            let unpacked = compile(&format!("{prefix}{header} {BODY}\n{}", rule("b")))?;
            // Node IDs are lineages, so equal graphs prove equal op_hash and lineage.
            assert_eq!(graph(&named), graph(&unpacked), "{prefix}{tune}");
            for name in ["a", "b"] {
                let (x, y) = (table(&named, name), table(&unpacked, name));
                assert_eq!(x.row, y.row, "{prefix}{tune}{name}");
                assert_eq!(x.columns, y.columns, "{prefix}{tune}{name}");
                assert_eq!(x.ephemeral, y.ephemeral, "{prefix}{tune}{name}");
                assert_eq!(y.ephemeral, prefix == "temp " && !tune.contains("disk") || tune.contains("temp"));
            }
            let root = &unpacked.graph.nodes[&table(&unpacked, "a").row.node];
            let expected = match (prefix, tune) {
                (_, t) if t.contains("disk") => PersistMode::Disk,
                (_, t) if t.contains("temp") => PersistMode::Ephemeral,
                ("store ", _) => PersistMode::Stored,
                ("disk ", _) => PersistMode::Disk,
                ("temp ", _) => PersistMode::Ephemeral,
                _ => PersistMode::Auto,
            };
            assert_eq!(root.persist, expected, "{prefix}{tune}");
        }
    }
    // The formatter keeps the form, and the formatted source means the same.
    let source = format!("let start=[5]\n{header} {BODY}");
    let formatted = tl_syntax::format(&source)?;
    assert!(formatted.contains("let (a, b) = loop(max_iters = 3)"), "{formatted}");
    assert_eq!(tl_syntax::format(&formatted)?, formatted);
    let reformatted = compile(&formatted.replacen("let start = [5]\n", "", 1))?;
    assert_eq!(graph(&reformatted), graph(&compile(&format!("{header} {BODY}"))?));
    Ok(())
}

#[test]
fn arity_must_match_the_explicit_return() {
    let three = BODY.replace("return (current, state)", "return (current, state, next_val)");
    for (source, bound, returned) in [
        (format!("let (a, b, c) = loop(max_iters = 2) {BODY}"), 3, 2),
        (format!("let (a, b) = loop(max_iters = 2) {three}"), 2, 3),
        (format!("let (a, b) = loop(max_iters = 2) {}", BODY.replace("(current, state)", "current")), 2, 1),
    ] {
        let err = error(&source);
        assert!(
            err.contains(&format!("wrong return arity for loop: {bound} names bound, {returned} returned")),
            "{err}"
        );
    }
}

#[test]
fn export_all_loops_cannot_be_unpacked() {
    let body = BODY.replace("  return (current, state)\n", "");
    let err = error(&format!("let (a, b) = loop(max_iters = 2) {body}"));
    assert!(err.contains("requires an explicit return (...)"), "{err}");
    // The single-name form keeps exporting every binding as a member.
    let c = compile(&format!("let rl = loop(max_iters = 2) {body}")).unwrap();
    assert!(c.names.tables.contains_key("main.tlane:rl.next_val"));
}

#[test]
fn typed_alternatives_and_non_names_are_rejected() {
    let err = error(&format!("let (a: A, b: B) = loop(max_iters = 2) {BODY}"));
    assert!(err.contains("record union"), "{err}");
    let err = error(&format!(
        "let (a, b) = loop(max_iters = 2) {}",
        BODY.replace("(current, state)", "(current, [1])")
    ));
    assert!(err.contains("expected loop return name"), "{err}");
}

#[test]
fn any_bound_name_tunes_the_loop() -> Result<()> {
    let base = format!("let (a, b) = loop(max_iters = 3) {BODY}");
    let untuned = compile(&base)?;
    for name in ["a", "b"] {
        let c = compile(&format!("{base}\ntune {name} {{ keep_checkpoints = 4 }}"))?;
        let root = &c.graph.nodes[&table(&c, name).row.node];
        assert!(matches!(root.kind, OpKind::Loop { .. }));
        assert_eq!(root.hints["keep_checkpoints"], "4", "{name}");
        // Physical hints never change identity.
        assert_eq!(root.id, table(&untuned, name).row.node);
    }
    Ok(())
}

#[test]
fn macro_bodies_can_unpack_loops() -> Result<()> {
    let c = compile(&format!(
        "fn ramp(start) {{\n  let (c, s) = loop(max_iters = 2) {BODY}\n  return (c, s)\n}}\nlet (x, y) = ramp(start)"
    ))?;
    let (x, y) = (table(&c, "x"), table(&c, "y"));
    assert_eq!(x.row.node, y.row.node);
    assert!(matches!(c.graph.nodes[&x.row.node].kind, OpKind::Loop { .. }));
    Ok(())
}

#[test]
fn a_loop_inside_a_loop_is_refused_also_behind_a_function() {
    let steps = |table: &str| {
        format!(
            "loop(max_iters=2) {{\n let state=[...{table},...next]\n let next=[...state]\n return next\n}}"
        )
    };
    let function = format!("fn deep(rows) {{\n let inner={}\n return inner\n}}", steps("rows"));
    let outer = |inner: &str| {
        format!(
            "let out=loop(max_iters=2) {{\n let all=[...one,...last]\n let last={inner}\n return last\n}}"
        )
    };
    for source in [
        format!("let one=[1]\n{}", outer(&steps("all"))),
        format!("let one=[1]\n{function}\n{}", outer("deep(all)")),
        // Both loops start from the same table.
        format!("let one=[1]\n{}", outer(&steps("one"))),
    ] {
        let error = error(&source);
        assert!(error.contains("loop out contains another loop"), "{error}");
    }
    // One loop can read another one.
    compile(&format!("let one=[1]\n{function}\nlet first=deep(one)\nlet second={}", steps("first"))).unwrap();
}
