mod fixtures;

use fixtures::no_sql;
use tl_graph::{ComputeShape, DesiredGraph, InvocationScope, OpKind, OpNode, PersistMode, SourceMap};
use tl_lang::Frontend;
use tl_source::{InMemoryVfs, Vfs};

const OPS: &str = r#"
from typing import Iterator
def inc(x:int)->int: return x+1
def dec(x:int)->int: return x-1
def total(rows:Iterator[int])->int: return sum(rows)
def vector(rows:list[int])->list[int]: return [x+1 for x in rows]
class Counter:
    def __init__(self, base:int)->None:
        self.base=base
    def __call__(self, x:int)->int:
        return x+self.base
"#;
const CALLS: &str = r#"
from "ops.py" import inc, dec, total
let data=[1,2]
let cols=data extend { a=inc(cols.value) b=dec(cols.value) }
let sum=total(data.value group all)
"#;

fn repo(src: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add("tl.toml", "[project]\nbranch='main'\n");
    repo.add("ops.py", OPS);
    repo.add("main.tlane", src);
    repo
}

fn column<'a>(g: &'a DesiredGraph, m: &SourceMap, file: &str, name: &str) -> &'a OpNode {
    let id = &m.tables[&format!("{file}:cols")].columns[name].node;
    &g.nodes[id]
}

#[test]
fn hints_apply_per_key_without_rekeying() {
    let mut frontend = Frontend::new(no_sql);
    let tl_graph::Compilation { graph: base, names: b_map } =
        frontend.compile(&repo(&format!("{CALLS} let n=4"))).unwrap();
    let src = format!(
        "{CALLS}{}",
        r#"
let n=4
tune cols.a { profile="gpu" retries=2 store="auto" }
tune inc, dec { profile="cpu" replicas=n*8 memory=2GB concurrency=4 }
tune inc { replicas=48 cost_per_1k_rows=2.50 }
tune * { retries=3 disk_cache="auto" timeout=500ms }
"#
    );
    let tl_graph::Compilation { graph, names: map } = frontend.compile(&repo(&src)).unwrap();
    assert!(graph.nodes.keys().eq(base.nodes.keys()));
    let a = column(&graph, &map, "main.tlane", "a");
    assert_eq!(a.op_hash, column(&base, &b_map, "main.tlane", "a").op_hash);
    assert_eq!(a.persist, PersistMode::Auto);
    for (name, value) in [
        ("replicas", "48"),
        ("profile", "gpu"),
        ("retries", "2"),
        ("timeout", "0.5"),
        ("disk_cache", "auto"),
        ("memory", "2147483648"),
        ("cost_per_1k_rows", "2.5"),
    ] {
        assert_eq!(a.hints[name], value);
    }
    let b = column(&graph, &map, "main.tlane", "b");
    assert_eq!(b.persist, PersistMode::Stored);
    assert_eq!(b.hints["profile"], "cpu");
    assert_eq!(b.hints["retries"], "3");
    assert_eq!(b.hints["replicas"], "32");
}

#[test]
fn caller_glob_and_edge_priority() {
    let mut files = repo(
        r#"
import "models/*.tlane" as models
import "models/one.tlane" as one
from "ops.py" import inc
let local=inc(7)
tune * { replicas=8 memory=1000 }
tune one.cols.a { replicas=16 }
tune models.*.inc { replicas=32 }
tune models.* { replicas=64 }
"#,
    );
    for (name, src) in [("one", CALLS.into()), ("two", CALLS.replace("[1,2]", "[3,4]"))] {
        files.add(&format!("models/{name}.tlane"), format!("{src} tune inc {{replicas=128}}"));
    }
    let tl_graph::Compilation { graph, names: map } = Frontend::new(no_sql).compile(&files).unwrap();
    let one = column(&graph, &map, "models/one.tlane", "a");
    assert_eq!(one.hints["replicas"], "16");
    assert!(!one.hints.contains_key("memory"));
    assert_eq!(column(&graph, &map, "models/two.tlane", "a").hints["replicas"], "32");
    assert_eq!(column(&graph, &map, "models/two.tlane", "b").hints["replicas"], "64");
    assert_eq!(graph.nodes[&map.tables["main.tlane:local"].row.node].hints["replicas"], "8");
}

#[test]
fn sibling_conflicts_require_common_override() {
    let mut frontend = Frontend::new(no_sql);
    let imports = "import \"left.tlane\" as left\nimport \"right.tlane\" as right\n";
    let mut files = repo(imports);
    files.add("shared.tlane", CALLS);
    for (branch, n) in [("left", 1), ("right", 2)] {
        files.add(
            &format!("{branch}.tlane"),
            format!("import \"shared.tlane\" as s\ntune s.inc {{ retries={n} }}"),
        );
    }
    let err = frontend.compile(&files).unwrap_err();
    assert!(err.to_string().contains("conflicting tune retries"), "{err}");
    files.add("main.tlane", format!("{imports}tune left.s.inc {{ retries=4 }}"));
    let tl_graph::Compilation { graph, names: map } = frontend.compile(&files).unwrap();
    assert_eq!(column(&graph, &map, "shared.tlane", "a").hints["retries"], "4");
}

#[test]
fn actor_hints() {
    let files = repo(
        r#"
from "ops.py" import Counter
actor counter=Counter(base=1)
let data=[1,2]
let out=counter(data.value)
tune counter { replicas=3 profile="gpu" memory=512MB }
"#,
    );
    let g = Frontend::new(no_sql).compile(&files).unwrap().graph;
    let actor = g.actors.values().next().unwrap();
    assert_eq!(actor.hints["replicas"], "3");
    assert_eq!(actor.hints["profile"], "gpu");
}

#[test]
fn reject_invalid_overrides() {
    let mut frontend = Frontend::new(no_sql);
    frontend.compile(&repo(CALLS)).unwrap();
    for rule in [
        "missing { retries=1 }",
        "inc { retries=0 }",
        "inc { retries=1.5 }",
        "inc { replicas=0 }",
        "inc { ranks=4 }",
        "inc { timeout=-1 }",
        "inc { profile=2 }",
        "inc { disk_cache=\"unknown\" }",
        "inc { batch=2 }",
        "inc { batch_size=2 }",
        "inc { keep_checkpoints=5 }",
        "inc { replicas=inc(2) }",
        "inc { cost_per_1k_rows=-1 }",
        "inc { store=\"whatever\" }",
        "sum { store=\"auto\" }",
    ] {
        let err = frontend.compile(&repo(&format!("{CALLS} tune {rule}"))).unwrap_err();
        assert!(err.to_string().contains("tune"), "{rule}: {err}");
    }
}

#[test]
fn nested_loop_edges_and_macro_outputs() {
    let mut frontend = Frontend::new(no_sql);
    let files = repo(
        r#"
from "ops.py" import inc, dec
fn work(src) {
  let plus=src extend { n=inc(plus.value)}
  let minus=src extend { n=dec(minus.value)}
  return (plus, minus)
}
let input=[3,4]
let (first,second)=work(input)
let rl=loop(max_iters=3) { let stage=inc(second.n) }
tune first.n { replicas=6 }
tune rl { keep_checkpoints=2 }
tune rl.stage { retries=4 }
"#,
    );
    let tl_graph::Compilation { graph, names: map } = frontend.compile(&files).unwrap();
    let first = &graph.nodes[&map.tables["main.tlane:first"].columns["n"].node];
    assert_eq!(first.hints["replicas"], "6");
    let root = &graph.nodes[&map.tables["main.tlane:rl"].row.node];
    assert_eq!(root.hints["keep_checkpoints"], "2");
    assert!(!root.hints.contains_key("retries"));
    let OpKind::Loop { body, .. } = &root.kind else { panic!("expected a loop") };
    let stage = body.nodes.values().find(|n| matches!(n.kind, OpKind::Compute { .. })).unwrap();
    assert_eq!(stage.hints["retries"], "4");
    let mut plain = files.clone();
    let source = plain.text("main.tlane").unwrap();
    plain.add("main.tlane", source.split_once("tune first.n").unwrap().0);
    let untuned = frontend.compile(&plain).unwrap().names;
    assert_eq!(root.id, untuned.tables["main.tlane:rl"].row.node);
}

#[test]
fn read_only_dependencies() {
    let mut frontend = Frontend::new(no_sql);
    let mut files = repo("import \"@dep/base.tlane\" as d");
    files.add("tl.toml", "[deps.dep]\ngit='https://github.com/acme/dep'\nrev='v1'\nstore=true");
    files.add("tl.lock","[deps.dep]\ngit='https://github.com/acme/dep'\nrev='v1'\nsha='0123456789012345678901234567890123456789'");
    files.add("@dep/base.tlane", "let rows=[1,2]");
    frontend.compile(&files).unwrap();
    files.add("main.tlane", "import \"@dep/base.tlane\" as d\ntune d.rows { retries=2 }");
    let err = frontend.compile(&files).unwrap_err();
    assert!(err.to_string().contains("read-only"), "{err}");
}

#[test]
fn shared_call_persistence_and_disk_cache() {
    let mut frontend = Frontend::new(no_sql);
    let calls = r#"
from "ops.py" import inc
let data=[1,2]
let cols=data extend { a=inc(cols.value) b=inc(cols.value) }
tune cols.a {store="auto" disk_cache="pin"}
"#;
    let tl_graph::Compilation { graph, names: map } = frontend.compile(&repo(calls)).unwrap();
    let a = column(&graph, &map, "main.tlane", "a");
    assert_eq!(a.id, column(&graph, &map, "main.tlane", "b").id);
    assert_eq!(a.persist, PersistMode::Stored);
    assert_eq!(a.hints["disk_cache"], "pin");
    let tl_graph::Compilation { graph, names: map } = frontend
        .compile(&repo(&format!("{calls} tune cols.b {{ store=\"auto\" disk_cache=\"off\" }}")))
        .unwrap();
    let a = column(&graph, &map, "main.tlane", "a");
    assert_eq!(a.persist, PersistMode::Auto);
    assert_eq!(a.hints["disk_cache"], "off");
    let tl_graph::Compilation { graph, names: map } =
        frontend.compile(&repo(&calls.replace("b=inc", "temp b=inc"))).unwrap();
    assert_eq!(column(&graph, &map, "main.tlane", "a").persist, PersistMode::Auto);
    assert!(frontend.compile(&repo(&calls.replace("\"pin\"", "true"))).is_err());
}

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
