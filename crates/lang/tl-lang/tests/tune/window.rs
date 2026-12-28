//! Batch and window sizing through `tune`, independent of resource hints.
use super::fixtures::no_sql;
use super::{CALLS, OpKind, OpNode, repo};
use tl_graph::{ComputeShape, InvocationScope};
use tl_lang::Frontend;

fn batch_graph(body: &str) -> tl_graph::Compilation {
    let source = format!("from \"ops.py\" import total, vector, inc\nlet t=[1,2,3,4,5,6]\n{body}");
    Frontend::new(no_sql).compile(&repo(&source)).unwrap()
}

fn window(node: &OpNode, keys: u32, count: u32) {
    let OpKind::Compute { call, .. } = &node.kind else { panic!("expected operation") };
    assert_eq!(call.scope, InvocationScope::Window { keys, count });
    assert!(!node.hints.contains_key("batch"));
}

#[test]
fn tuning_replaces_the_width_without_changing_the_batch_mode() {
    let compile = |options, tune| {
        let tl_graph::Compilation { graph: g, names: m } =
            batch_graph(&format!("let out=vector(t{options}) {tune}"));
        g.nodes[&m.tables["main.tlane:out"].row.node].clone()
    };
    let rule = "tune vector { batch = 16 }";
    let fixed = compile(", @batch=5", rule);
    window(&fixed, 0, 16);
    assert!(matches!(fixed.kind, OpKind::Compute { shape: ComputeShape::ManyToMany, .. }));
    assert_eq!(fixed.id, compile(", @batch=16", "").id);
    assert_ne!(fixed.id, compile(", @batch=5", "").id);

    let vector = compile(", @batch<=10", rule);
    assert!(matches!(vector.kind, OpKind::Compute { shape: ComputeShape::Map1To1, .. }));
    assert_ne!(fixed.id, vector.id);
    assert_eq!(vector.hints["batch"], "16");
    for (options, tuning, expected) in
        [(", @batch<=10", "", "10"), (", @batch<=1", "", "1"), (", @batch<=16", "", "16"), ("", rule, "16")]
    {
        let other = compile(options, tuning);
        assert_eq!(other.id, vector.id);
        assert_eq!(other.op_hash, vector.op_hash);
        assert_eq!(other.hints["batch"], expected);
    }
}

#[test]
fn window_overrides_precede_sharing_and_downstream_hashes() {
    let src = "
        let t2=[{n:2,k:1}] let a=total(t2.n group by t2.k, @batch=5)
        let b=total(t2.n group by t2.k, @batch=5)
        let c=inc(b.value)
        let alias=b";
    let tl_graph::Compilation { graph, names: map } =
        batch_graph(&format!("{src} tune total {{batch=9}} tune alias {{batch=8*2}}"));
    let direct = batch_graph(
        &src.replace("b=total(t2.n group by t2.k, @batch=5)", "b=total(t2.n group by t2.k, @batch=16)"),
    )
    .names;
    window(&graph.nodes[&map.tables["main.tlane:a"].row.node], 1, 9);
    window(&graph.nodes[&map.tables["main.tlane:b"].row.node], 1, 16);
    for name in ["main.tlane:b", "main.tlane:c"] {
        assert_eq!(map.tables[name].row, direct.tables[name].row);
    }
}

#[test]
fn window_override_through_a_forwarding_macro_is_independent_of_binding_order() {
    let rows = "let a=total(t, @batch=5)";
    let forward = "fn identity(x){return x} let other=identity(a)";
    for (first, second) in [(rows, forward), (forward, rows)] {
        let tl_graph::Compilation { graph: g, names: m } =
            batch_graph(&format!("{first} {second} tune other {{batch=16}}"));
        window(&g.nodes[&m.tables["main.tlane:a"].row.node], 0, 16);
    }
}

#[test]
fn imported_macro_and_loop_window_sizes_follow_tune_precedence() {
    let mut files = repo(
        r#"
        import "source.tlane" as src
        tune src.total { batch=4 }
        tune src.first { batch=6 }
        tune src.run.step { batch=7 }
    "#,
    );
    files.add(
        "source.tlane",
        r#"
        from "ops.py" import total
        let t=[1,2,3]
        fn aggregate(rows) { let grouped=total(rows, @batch=1) return grouped }
        let first=aggregate(t)
        let second=aggregate(t)
        let run=loop(max_iters=2) { let step=total(t, @batch=1) }
        tune total { batch=2 }
    "#,
    );
    let tl_graph::Compilation { graph: g, names: m } = Frontend::new(no_sql).compile(&files).unwrap();
    let get = |name| &g.nodes[&m.tables[&format!("source.tlane:{name}")].row.node];
    window(get("first"), 0, 6);
    window(get("second"), 0, 4);
    let OpKind::Loop { body, .. } = &get("run").kind else { panic!("expected loop") };
    window(body.nodes.values().next().unwrap(), 0, 7);
}

#[test]
fn merged_vectors_use_the_smaller_default_until_tuned() {
    for (a, b) in [(12, 3), (3, 12)] {
        let src = format!("let a=vector(t, @batch<={a}) let b=vector(t, @batch<={b})");
        for (rule, width) in [("", "3"), ("tune b {batch=16}", "16")] {
            let tl_graph::Compilation { graph: g, names: m } = batch_graph(&format!("{src} {rule}"));
            let row = &m.tables["main.tlane:a"].row;
            assert_eq!(row, &m.tables["main.tlane:b"].row);
            assert_eq!(g.nodes[&row.node].hints["batch"], width);
        }
    }
}

#[test]
fn invalid_batch_modes_and_overrides_are_rejected() {
    for body in [
        "inc(t, @batch<=10)",
        "inc(t, @batch=5)",
        "total(t, @batch<=10)",
        "vector(t, @batch<=10) tune vector {batch_size=2}",
        "vector(t, @batch=5) tune vector {batch=0}",
        "vector(t, @batch<=10) tune vector {batch=1.5}",
        "vector(t, @batch=5) tune vector {batch=4294967296}",
        "vector(t group all) tune vector {batch=2}",
    ] {
        let src = format!("from \"ops.py\" import total, vector, inc\nlet t=[1,2]\nlet out={body}");
        assert!(Frontend::new(no_sql).compile(&repo(&src)).is_err(), "{body}");
    }
}

#[test]
fn logical_batch_override_follows_projected_aliases() {
    for view in ["base pick { value }", "wrapped(base) pick { value }"] {
        let c = batch_graph(&format!(
            "fn wrapped(t) {{return t}} let base=total(t, @batch=2) let shown={view} tune shown {{batch=3}}"
        ));
        let row = &c.names.tables["main.tlane:shown"].row;
        assert_eq!(row, &c.names.tables["main.tlane:base"].row);
        window(&c.graph.nodes[&row.node], 0, 3);
    }
}

#[test]
fn resource_hints_reject_out_of_range_values() {
    let mut frontend = Frontend::new(no_sql);
    for bad in [
        "cpu=0",
        "cpu=-1",
        "cpu=0.0001",
        "cpu=5000",
        "cpu=\"1\"",
        "gpus=-0.5",
        "gpus=0.0001",
        "ram=0",
        "ram=-1GB",
        "disk=0KB",
        "vram=-1",
        "memory=1GB",
    ] {
        let err = frontend.compile(&repo(&format!("{CALLS}\ntune inc {{ {bad} }}"))).unwrap_err();
        assert!(err.to_string().contains("tune"), "{bad}: {err}");
    }
    for good in ["cpu=0.001", "gpus=0", "vram=0", "ram=1"] {
        frontend.compile(&repo(&format!("{CALLS}\ntune inc {{ {good} }}"))).unwrap();
    }
}
