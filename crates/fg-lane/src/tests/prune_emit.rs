//! TDD tests for single-engine graph pruning (`prune_graph_to_targets`) and clean 3-file snapshot
//! emission (`emit_pruned_snapshot`).

use crate::{
    check, emit_pruned_snapshot, load_project, lower, lower_with_project, parse, prune_graph_to_targets,
    resolve_file,
};
use fg_logic::ir::Target;
use fg_model::rpc::{RunOptions, Slice, SliceRows};
use std::collections::BTreeSet;
use std::path::Path;

fn write(dir: &Path, rel: &str, content: &str) -> std::path::PathBuf {
    let p = dir.join(rel);
    if let Some(parent) = p.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&p, content).unwrap();
    p
}

#[test]
fn prune_drops_dead_tables_cols_ops_and_recomputes_edge_hashes() {
    let tmp = tempfile::tempdir().unwrap();
    write(
        tmp.path(),
        "ops.py",
        r#"
def used_op(x: str) -> str:
    return x.upper()

def dead_op(x: str) -> str:
    return x.lower()
"#,
    );
    let tlane = write(
        tmp.path(),
        "pipe.tlane",
        r#"
namespace demo
from python("./ops.py") import used_op, dead_op

let dead_root $= {
    id: str
    val: str
} = [
    { id: "0", val: "unused" }
]

let docs $= {
    id: str
    text: str
} = [
    { id: "1", text: "hello" }
]

let out $= {
    from docs
    kept $= used_op(docs.text)
    unused_col $= dead_op(docs.text)
}
"#,
    );
    let trun = write(
        tmp.path(),
        "pipe.trun",
        r#"
project("p1")
import "./pipe.tlane"

tune used_op(batch = 4)
tune dead_op(batch = 8)
worker w_used(ops = [used_op], cpu = 1)
worker w_dead(ops = [dead_op], cpu = 2)
run only_kept(out.kept)
"#,
    );

    let resolved = load_project(&trun).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);

    let targets = lowered.runs["only_kept"].targets.clone();
    let pruned = prune_graph_to_targets(&lowered, Some(&targets), &[]);

    assert!(pruned.reach_ops.contains("used_op"));
    assert!(!pruned.reach_ops.contains("dead_op"));
    assert!(pruned.reach_tables.iter().any(|t| t.ends_with(".docs")));
    assert!(!pruned.reach_tables.iter().any(|t| t.ends_with(".dead_root")));

    let snap = emit_pruned_snapshot(&pruned, Some(&report), &RunOptions::default(), Some("only_kept"))
        .expect("snapshot should be emitted");
    assert!(snap.tlane.contains("namespace demo"));
    assert!(snap.tlane.contains("used_op"));
    assert!(!snap.tlane.contains("dead_op"));
    assert!(!snap.tlane.contains("dead_root"));
    assert!(!snap.tlane.contains("unused_col"));
    assert!(snap.trun.contains("project(\"p1\")"));
    assert!(snap.trun.contains("tune used_op"));
    assert!(!snap.trun.contains("tune dead_op"));
    assert!(snap.trun.contains("worker w_used"));
    assert!(!snap.trun.contains("worker w_dead"));
    assert!(snap.tvar.is_none());

    // Round-trip: save emitted files into a fresh dir, parse + check --strict + lower,
    // and verify edge_hashes match runtime-pruned edge_hashes 100%!
    let rt_dir = tempfile::tempdir().unwrap();
    write(rt_dir.path(), "pipeline.tlane", &snap.tlane);
    let rt_trun = write(rt_dir.path(), "pipeline.trun", &snap.trun);
    let rt_res = load_project(&rt_trun).unwrap();
    let rt_rep = check(&rt_res, true).unwrap();
    let rt_low = lower(&rt_res, &rt_rep);

    let _ = tlane;
    assert_eq!(
        pruned.lowered.edge_hashes, rt_low.edge_hashes,
        "emitted snapshot must re-lower to identical edge_hashes"
    );
}

#[test]
fn emit_sanitizes_aliased_module_imports_and_keeps_consts_types_tvar() {
    let tmp = tempfile::tempdir().unwrap();
    write(
        tmp.path(),
        "ops.py",
        r#"
from typing import TypedDict

class Doc(TypedDict):
    id: str
    text: str

def clean(text: str, prefix: str) -> Doc:
    return {"id": "1", "text": prefix + text}
"#,
    );
    write(
        tmp.path(),
        "sub.tlane",
        r#"
namespace sub_ns
from python("./ops.py") import clean

type Doc {
    id: str
    text: str
}

type UnusedType {
    x: int
    y: str
}

let PFX = "hi:"
let UNUSED_CONST = 999

let docs $= {
    id: str
    text: str
}

let cleaned $= {
    from docs
    out $= clean(docs.text, PFX)
}
"#,
    );
    write(
        tmp.path(),
        "vars.tvar",
        r#"
docs = from_store("shared_docs")
unused_var = 42
"#,
    );
    let trun = write(
        tmp.path(),
        "entry.trun",
        r#"
project("p2")
vars "./vars.tvar"
import "./sub.tlane" as m
run main(m.cleaned)
"#,
    );

    let resolved = load_project(&trun).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);
    let targets = lowered.runs["main"].targets.clone();
    let pruned = prune_graph_to_targets(&lowered, Some(&targets), &[]);
    let snap = emit_pruned_snapshot(&pruned, Some(&report), &RunOptions::default(), Some("main"))
        .expect("snapshot should be emitted");

    assert!(snap.tlane.contains("m__docs"), "dotted name must be sanitized: {}", snap.tlane);
    assert!(snap.tlane.contains("m__cleaned"), "dotted name must be sanitized: {}", snap.tlane);
    assert!(snap.tlane.contains("m__PFX"), "const binding must be kept: {}", snap.tlane);
    assert!(!snap.tlane.contains("UNUSED_CONST"));
    assert!(!snap.tlane.contains("UnusedType"));
    assert!(snap.tlane.contains("type Doc"));

    // Must parse & pass strict check in fresh dir (no invalid dotted declaration names).
    let rt_dir = tempfile::tempdir().unwrap();
    write(rt_dir.path(), "pipeline.tlane", &snap.tlane);
    if let Some(tv) = &snap.tvar {
        write(rt_dir.path(), "pipeline.tvar", tv);
    }
    let rt_trun = write(rt_dir.path(), "pipeline.trun", &snap.trun);
    let rt_res = load_project(&rt_trun).unwrap();
    let rt_rep = check(&rt_res, true).unwrap();
    let rt_low = lower_with_project(&rt_res, &rt_rep, &Default::default(), Some("p2"));
    assert!(!rt_low.edge_hashes.is_empty());
}

#[test]
fn prune_seeds_slice_views_and_keeps_actor_nodes() {
    let tmp = tempfile::tempdir().unwrap();
    write(
        tmp.path(),
        "ops.py",
        r#"
class Scorer:
    def __init__(self, scale: int) -> None:
        self.scale = scale
    def __call__(self, x: int) -> int:
        return x * self.scale
"#,
    );
    let tlane = write(
        tmp.path(),
        "actor_slice.tlane",
        r#"
namespace act
from python("./ops.py") import Scorer

actor scorer = Scorer(2)

let items $= {
    id: str
    n: int
} = [
    { id: "1", n: 3 }
]

let slice_src $= {
    id: str
    flag: bool
} = [
    { id: "1", flag: true }
]

let slice_view = sql`SELECT _id FROM ${slice_src} WHERE flag = true`

let scored $= {
    from items
    s $= scorer(items.n)
}
"#,
    );
    let resolved = load_project(&tlane).unwrap();
    let report = check(&resolved, false).unwrap();
    let lowered = lower(&resolved, &report);

    let slice_view_name = lowered
        .graph
        .nodes
        .keys()
        .find_map(|n| match n {
            fg_logic::ir::Name::View(v) => Some(v.clone()),
            _ => None,
        })
        .expect("slice view should exist");
    let slice = Slice {
        op: "scorer".into(),
        sql: format!("SELECT _id FROM \"{slice_view_name}\""),
        params: "{}".into(),
        rows: SliceRows::Also,
    };
    let scored_tbl = lowered.table_names["scored"].clone();
    let targets = BTreeSet::from([Target::Table(scored_tbl)]);
    let pruned = prune_graph_to_targets(&lowered, Some(&targets), &[slice]);

    // Slice view AND its upstream table slice_src must be kept!
    assert!(pruned.reach_nodes.contains(&fg_logic::ir::Name::View(slice_view_name)));
    assert!(pruned.reach_tables.iter().any(|t| t.ends_with(".slice_src")));
    // Actor node must be kept!
    assert!(pruned.reach_nodes.contains(&fg_logic::ir::Name::Actor("scorer".into())));

    let snap = emit_pruned_snapshot(&pruned, Some(&report), &RunOptions::default(), None).unwrap();
    assert!(snap.tlane.contains("actor scorer = Scorer(2)"));
    assert!(snap.tlane.contains("slice_src"));
    // Re-parse check
    let parsed = parse(&snap.tlane).unwrap();
    let _ = resolve_file(parsed).unwrap();
}

#[test]
fn emit_preserves_tvar_secrets_tuple_ephemeral_and_option_a_namespace() {
    let tmp = tempfile::tempdir().unwrap();
    write(
        tmp.path(),
        "ops.py",
        r#"
def pair(x: str, key: str, mult: int) -> tuple[str, int]:
    return (x, len(x) * mult)

def fmt_len(n: int) -> str:
    return str(n)
"#,
    );
    write(
        tmp.path(),
        "other.tlane",
        r#"
namespace other_ns
from python("./ops.py") import pair

let src $= {
    id: str
    text: str
}
"#,
    );
    write(
        tmp.path(),
        "entry.tlane",
        r#"
namespace entry_ns
import "./other.tlane"
from python("./ops.py") import pair, fmt_len

let derived $= {
    from src
    (a, b) = pair(src.text, secret("API_KEY"), MULT)
    label $= fmt_len(derived.b)
}
"#,
    );
    write(
        tmp.path(),
        "vars.tvar",
        r#"
src = from_store("shared_src")
MULT = 3
UNUSED = 99
"#,
    );
    let trun = write(
        tmp.path(),
        "run.trun",
        r#"
project("p3")
vars "./vars.tvar"
import "./entry.tlane"
run main(derived.label)
"#,
    );

    let resolved = load_project(&trun).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);
    let targets = lowered.runs["main"].targets.clone();
    let pruned = prune_graph_to_targets(&lowered, Some(&targets), &[]);
    let snap = emit_pruned_snapshot(&pruned, Some(&report), &RunOptions::default(), Some("main")).unwrap();

    // Option A: single entry namespace emitted
    assert!(snap.tlane.contains("namespace entry_ns"), "got:\n{}", snap.tlane);
    assert!(!snap.tlane.contains("namespace other_ns"));
    // Secret stays symbolic, tuple + ephemeral column kept
    assert!(snap.tlane.contains("secret(\"API_KEY\")"));
    assert!(snap.tlane.contains("(a, b) = pair("));
    assert!(snap.tlane.contains("label $= fmt_len(derived.b)"));
    // .tvar contains only used seed + scalar
    let tv = snap.tvar.as_deref().expect("tvar must be emitted");
    assert!(tv.contains("src = from_store(\"shared_src\")"));
    assert!(tv.contains("MULT = 3"));
    assert!(!tv.contains("UNUSED"));
    assert!(snap.trun.contains("vars \"./pipeline.tvar\""));

    // Round-trip: parse + check --strict + identical edge_hashes!
    let rt_dir = tempfile::tempdir().unwrap();
    write(rt_dir.path(), "pipeline.tlane", &snap.tlane);
    write(rt_dir.path(), "pipeline.tvar", tv);
    let rt_trun = write(rt_dir.path(), "pipeline.trun", &snap.trun);
    let rt_res = load_project(&rt_trun).unwrap();
    let rt_rep = check(&rt_res, true).unwrap();
    let rt_low = lower(&rt_res, &rt_rep);
    let rt_pruned = prune_graph_to_targets(&rt_low, Some(&rt_low.runs["main"].targets), &[]);
    assert_eq!(pruned.lowered.edge_hashes, rt_pruned.lowered.edge_hashes);
}

#[test]
fn emit_resolves_fg_toml_named_py_sources_for_standalone_replay() {
    let tmp = tempfile::tempdir().unwrap();
    write(tmp.path(), "fg.toml", "[sources]\nhn = \".\"\n");
    write(tmp.path(), "ops.py", "def dbl(x: int) -> int:\n    return x * 2\n");
    write(
        tmp.path(),
        "pipeline.tlane",
        "namespace hn_ns\nfrom python(\"hn:ops.py\") import dbl\nlet nums $= {\n  x: int\n  y $= dbl(nums.x)\n} = [{ x: 2 }]\n",
    );
    let trun = write(
        tmp.path(),
        "pipeline.trun",
        "project(\"p_hn\")\nimport \"./pipeline.tlane\"\nrun main(nums)\n",
    );
    let resolved = load_project(&trun).unwrap();
    let report = check(&resolved, true).unwrap();
    let lowered = lower(&resolved, &report);
    let pruned = prune_graph_to_targets(&lowered, Some(&lowered.runs["main"].targets), &[]);
    let snap = emit_pruned_snapshot(&pruned, Some(&report), &RunOptions::default(), Some("main")).unwrap();
    assert!(!snap.tlane.contains("\"hn:ops.py\""), "named source must be resolved: {}", snap.tlane);
    let rt_dir = tempfile::tempdir().unwrap();
    write(rt_dir.path(), "pipeline.tlane", &snap.tlane);
    let rt_trun = write(rt_dir.path(), "pipeline.trun", &snap.trun);
    let rt_res = load_project(&rt_trun).unwrap();
    assert!(check(&rt_res, true).is_ok(), "emitted snapshot must pass check without fg.toml");
}
