use tl_graph::{DesiredGraph, OpKind, OpNode, PersistMode, SourceMap};
use tl_lang::compile;
use tl_source::{InMemoryVfs, Vfs};

const OPS: &str = r#"
from typing import Iterator
def inc(x:int)->int: return x+1
def dec(x:int)->int: return x-1
def total(rows:Iterator[int])->int: return sum(rows)
class Counter:
    def __init__(self, base:int)->None:
        self.base=base
    def __call__(self, x:int)->int:
        return x+self.base
"#;
const CALLS: &str = r#"
from "ops.py" import inc, dec, total
let data=[1,2]
let cols={ from data a=inc(cols.value) b=dec(cols.value) }
let sum=total(stream(data.value))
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
    let (base, b_map) = compile(&repo(CALLS)).unwrap();
    let src = format!(
        "{CALLS}{}",
        r#"
let n=4
tune cols.a { profile="gpu" retries=2 store="auto" }
tune inc, dec { profile="cpu" batch_size=n*8 memory=2GB concurrency=4 }
tune inc { batch_size=48 cost_per_1k_rows=2.50 }
tune * { retries=3 disk_cache="auto" timeout=500ms }
"#
    );
    let (graph, map) = compile(&repo(&src)).unwrap();
    assert!(graph.nodes.keys().eq(base.nodes.keys()));
    let a = column(&graph, &map, "main.tlane", "a");
    assert_eq!(a.op_hash, column(&base, &b_map, "main.tlane", "a").op_hash);
    assert_eq!(a.persist, PersistMode::Auto);
    for (name, value) in [
        ("batch_size", "48"),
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
    assert_eq!(b.hints["batch_size"], "32");
}

#[test]
fn caller_glob_and_edge_priority() {
    let mut files = repo(
        r#"
import "models/*.tlane" as models
import "models/one.tlane" as one
from "ops.py" import inc
let local=inc(7)
tune * { batch_size=8 memory=1000 }
tune one.cols.a { batch_size=16 }
tune models.*.inc { batch_size=32 }
tune models.* { batch_size=64 }
"#,
    );
    for (name, src) in [("one", CALLS.into()), ("two", CALLS.replace("[1,2]", "[3,4]"))] {
        files.add(&format!("models/{name}.tlane"), format!("{src} tune inc {{batch_size=128}}"));
    }
    let (graph, map) = compile(&files).unwrap();
    let one = column(&graph, &map, "models/one.tlane", "a");
    assert_eq!(one.hints["batch_size"], "16");
    assert!(!one.hints.contains_key("memory"));
    assert_eq!(column(&graph, &map, "models/two.tlane", "a").hints["batch_size"], "32");
    assert_eq!(column(&graph, &map, "models/two.tlane", "b").hints["batch_size"], "64");
    assert_eq!(graph.nodes[&map.tables["main.tlane:local"].row.node].hints["batch_size"], "8");
}

#[test]
fn sibling_conflicts_require_common_override() {
    let imports = "import \"left.tlane\" as left\nimport \"right.tlane\" as right\n";
    let mut files = repo(imports);
    files.add("shared.tlane", CALLS);
    for (branch, n) in [("left", 1), ("right", 2)] {
        files.add(
            &format!("{branch}.tlane"),
            format!("import \"shared.tlane\" as s\ntune s.inc {{ retries={n} }}"),
        );
    }
    let err = compile(&files).unwrap_err();
    assert!(err.to_string().contains("conflicting tune retries"), "{err}");
    files.add("main.tlane", format!("{imports}tune left.s.inc {{ retries=4 }}"));
    let (graph, map) = compile(&files).unwrap();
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
    let (g, _) = compile(&files).unwrap();
    let actor = g.actors.values().next().unwrap();
    assert_eq!(actor.hints["replicas"], "3");
    assert_eq!(actor.hints["profile"], "gpu");
}

#[test]
fn reject_invalid_overrides() {
    compile(&repo(CALLS)).unwrap();
    for rule in [
        "missing { retries=1 }",
        "inc { retries=0 }",
        "inc { retries=1.5 }",
        "inc { batch_size=0 }",
        "inc { ranks=4 }",
        "inc { timeout=-1 }",
        "inc { profile=2 }",
        "inc { disk_cache=\"unknown\" }",
        "inc { replicas=2 }",
        "inc { keep_checkpoints=5 }",
        "inc { batch_size=inc(2) }",
        "inc { cost_per_1k_rows=-1 }",
        "inc { store=\"whatever\" }",
        "sum { store=\"auto\" }",
    ] {
        let err = compile(&repo(&format!("{CALLS} tune {rule}"))).unwrap_err();
        assert!(err.to_string().contains("tune"), "{rule}: {err}");
    }
}

#[test]
fn nested_loop_edges_and_macro_outputs() {
    let files = repo(
        r#"
from "ops.py" import inc, dec
fn work(src) {
  let plus={from src n=inc(plus.value)}
  let minus={from src n=dec(minus.value)}
  return (plus, minus)
}
let input=[3,4]
let (first,second)=work(input)
let rl=loop(max_iters=3) { let stage=inc(second.n) }
tune first.n { batch_size=6 }
tune rl { keep_checkpoints=2 }
tune rl.stage { retries=4 }
"#,
    );
    let (graph, map) = compile(&files).unwrap();
    let first = &graph.nodes[&map.tables["main.tlane:first"].columns["n"].node];
    assert_eq!(first.hints["batch_size"], "6");
    let root = &graph.nodes[&map.tables["main.tlane:rl"].row.node];
    assert_eq!(root.hints["keep_checkpoints"], "2");
    assert!(!root.hints.contains_key("retries"));
    let OpKind::Loop { body, .. } = &root.kind else { panic!("expected a loop") };
    let stage = body.nodes.values().find(|n| matches!(n.kind, OpKind::Compute { .. })).unwrap();
    assert_eq!(stage.hints["retries"], "4");
    let mut plain = files.clone();
    let source = plain.text("main.tlane").unwrap();
    plain.add("main.tlane", source.split_once("tune first.n").unwrap().0);
    let (_, untuned) = compile(&plain).unwrap();
    assert_eq!(root.id, untuned.tables["main.tlane:rl"].row.node);
}

#[test]
fn read_only_dependencies() {
    let mut files = repo("import \"@dep/base.tlane\" as d");
    files.add("tl.toml", "[deps.dep]\ngit='https://github.com/acme/dep'\nrev='v1'\nstore=true");
    files.add("tl.lock","[deps.dep]\ngit='https://github.com/acme/dep'\nrev='v1'\nsha='0123456789012345678901234567890123456789'");
    files.add("@dep/base.tlane", "let rows=[1,2]");
    compile(&files).unwrap();
    files.add("main.tlane", "import \"@dep/base.tlane\" as d\ntune d.rows { retries=2 }");
    let err = compile(&files).unwrap_err();
    assert!(err.to_string().contains("read-only"), "{err}");
}

#[test]
fn shared_call_persistence_and_disk_cache() {
    let calls = r#"
from "ops.py" import inc
let data=[1,2]
let cols={ from data a=inc(cols.value) b=inc(cols.value) }
tune cols.a {store="auto" disk_cache="pin"}
"#;
    let (graph, map) = compile(&repo(calls)).unwrap();
    let a = column(&graph, &map, "main.tlane", "a");
    assert_eq!(a.id, column(&graph, &map, "main.tlane", "b").id);
    assert_eq!(a.persist, PersistMode::Stored);
    assert_eq!(a.hints["disk_cache"], "pin");
    let (graph, map) =
        compile(&repo(&format!("{calls} tune cols.b {{ store=\"auto\" disk_cache=\"off\" }}"))).unwrap();
    let a = column(&graph, &map, "main.tlane", "a");
    assert_eq!(a.persist, PersistMode::Auto);
    assert_eq!(a.hints["disk_cache"], "off");
    let (graph, map) = compile(&repo(&calls.replace("b=inc", "temp b=inc"))).unwrap();
    assert_eq!(column(&graph, &map, "main.tlane", "a").persist, PersistMode::Auto);
    assert!(compile(&repo(&calls.replace("\"pin\"", "true"))).is_err());
}
