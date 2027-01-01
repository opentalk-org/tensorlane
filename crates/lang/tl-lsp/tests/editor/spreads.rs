//! How the calls of a spread's writers fold back into the one call written.
use super::at;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use tl_core::{Map, Result};
use tl_graph::Schema;
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const OPS: &str =
    "def describe(x: float) -> float: return x + 1\ndef mix(x: float, all: list[float]) -> float: return x\n";
const WRITERS: &str = "let a = [{ x: 1.5 }]\nlet b = [{ x: 2 }]\nlet clips = [...a, ...b]\n";

/// Every view here casts one column.
fn sql(_: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
    Ok(inputs.values().next().unwrap().clone())
}

fn graph(files: &[(&str, &str)]) -> Value {
    let mut fs = InMemoryVfs::default();
    fs.add("ops.py", OPS);
    for (file, text) in files {
        fs.add(file, *text);
    }
    tl_lsp::Editor::default()
        .request(&mut Frontend::new(sql), &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap()
}

fn main(source: &str) -> Value {
    graph(&[("main.tlane", &format!("from \"ops.py\" import describe, mix\n{source}"))])
}

/// The node of a table's rows, among the nodes and tables of a graph or loop body.
fn rows<'a>(graph: &'a Value, table: &str) -> &'a Value {
    let table = graph["tables"].as_array().unwrap().iter().find(|t| t["name"] == table).unwrap();
    node(graph, &table["row"]["node"]).unwrap()
}

fn node<'a>(graph: &'a Value, id: &Value) -> Option<&'a Value> {
    graph["nodes"].as_array().unwrap().iter().find(|n| n["id"] == *id)
}

fn ids(nodes: &Value, name: &str) -> BTreeSet<String> {
    let named = nodes.as_array().unwrap().iter().filter(|n| n["name"] == name);
    named.map(|n| n["id"].as_str().unwrap().to_owned()).collect()
}

fn listed(ids: &Value) -> BTreeSet<String> {
    ids.as_array().unwrap().iter().map(|id| id.as_str().unwrap().to_owned()).collect()
}

#[test]
fn a_call_over_a_spread_names_its_calls_views_and_written_inputs() {
    let graph = main(&format!("{WRITERS}let takes = describe(clips.x)\n"));
    let (clips, takes) = (rows(&graph, "main.tlane:clips"), rows(&graph, "main.tlane:takes"));
    let spread = &takes["spread"];
    assert_eq!(spread["calls"].as_array().unwrap().len(), 2, "{graph}");
    assert_eq!(listed(&spread["calls"]), ids(&graph["nodes"], "describe"));
    // Only `b` stores integers, which its call reads as floats.
    assert_eq!(spread["views"].as_array().unwrap().len(), 1, "{graph}");
    assert_eq!(listed(&spread["views"]), ids(&graph["nodes"], "SQL"));
    let input = |slot: &str, column: Value, ordinal: Value| json!({"id":clips["id"],"port":"","column":column,"ordinal":ordinal,"slot":slot});
    assert_eq!(
        spread["inputs"],
        json!([input("pos:0", json!("x"), json!(0)), input("row", json!(null), json!(null))])
    );
    // A spread that is written as one has nothing to fold.
    let folded = graph["nodes"].as_array().unwrap().iter().filter(|n| n.get("spread").is_some());
    assert_eq!(folded.count(), 1);
}

// These were recorded before the graph told what a spread was written as.
#[test]
fn what_a_spread_was_written_as_changes_no_identity() {
    let graph = main(&format!("{WRITERS}let takes = describe(clips.x)\n"));
    let found = graph["nodes"].as_array().unwrap().iter();
    let found: BTreeSet<_> = found
        .map(|n| [&n["name"], &n["id"], &n["op_hash"]].map(|field| field.as_str().unwrap().to_owned()))
        .collect();
    let union = "460edb6a0cd0b9a00c46e579b9d668f6f4c0b807f86acc25c5f691e243c179d2";
    let describe = "3707ff86f13fd1c3312f5b479d04558a9ac5b166233857953473ad109cc8b9d1";
    let expected = [
        [
            "Input",
            "2b00b6d8a5bd0116778304ffd73ea13228b1b6b18247c026238d19770b0ad6a8",
            "065a26e275386b1269f993e477c47e5df3d5710971cd9bde08ea2aacfe6a5c8b",
        ],
        [
            "Input",
            "79ba9fafe0d9b6130509af1da1f57d8c34e24998dbdb359003767c77bdba6095",
            "8f86c14f0fb674e8596aeef7c7a8da7a73e8c42e47799e48a787c759d3d8f9dd",
        ],
        [
            "SQL",
            "216fd8215f97f6c479044fc73a42c8c2a0bb81fa718e8633da4ae94f46f20ac9",
            "12eefc46c023d17eec70ae422054df06412e317133373397d0adea0264ac7262",
        ],
        ["Union", "2e32ce6b59a75bc08c93c3e1ec3a48b6d53a196603c4364c593ddf8e4fd9e9e7", union],
        ["Union", "ead17783ff2abf3860a1ccfaf209b8439fb19bfdda74a6193aae0953eac5d9eb", union],
        ["describe", "7bad5c0437b08006f90b6cfc35e9159b906a3157db45cb275f193a35f0e0a8c0", describe],
        ["describe", "fc2188d6956c8afe8ff9ec08ecc32351b12e174978da577e3cb2f1aa3b962503", describe],
    ];
    assert_eq!(found, expected.map(|node| node.map(str::to_owned)).into_iter().collect());
}

// The per-writer calls read the writers, so only the written inputs lead to a
// spread that no table of the open document names.
#[test]
fn the_spread_of_another_file_or_fn_is_part_of_the_graph() {
    let lib = format!(
        "from \"ops.py\" import describe\n{WRITERS}fn stage(p, q) {{\n  let both = [...q, ...p]\n  return describe(both.x)\n}}\n"
    );
    let imports = "from \"ops.py\" import describe\nimport \"lib.tlane\" as lib\n";
    for source in [
        "let takes = describe(lib.clips.x)\n",
        "let takes = lib.stage(lib.a, lib.b)\n",
        "let seen = loop(max_iters = 2) {\n  let takes = describe(lib.clips.x)\n  return takes\n}\n",
    ] {
        let graph = graph(&[("lib.tlane", &lib), ("main.tlane", &format!("{imports}{source}"))]);
        let nodes = graph["nodes"].as_array().unwrap();
        let all = nodes.iter().chain(nodes.iter().filter_map(|n| n["body"]["nodes"].as_array()).flatten());
        let [spread] = all.filter_map(|n| n.get("spread")).collect::<Vec<_>>()[..] else { panic!("{graph}") };
        for input in spread["inputs"].as_array().unwrap() {
            let written = node(&graph, &input["id"]).unwrap_or_else(|| panic!("{source}: {graph}"));
            assert_eq!(written["name"], "Union");
        }
    }
}

#[test]
fn a_previous_iteration_that_a_spread_call_reads_is_its_binding() {
    let graph = main(&format!(
        "{WRITERS}let start = [1.5]\nlet done = loop(max_iters = 2) {{\n  let state = [...start, ...next]\n  let takes = mix(clips.x, broadcast(state.value))\n  let next = describe(state.value)\n  return takes\n}}\n"
    ));
    let nodes = graph["nodes"].as_array().unwrap();
    let body = &nodes.iter().find(|n| n["kind"] == "Loop").unwrap()["body"];
    let takes = body["nodes"].as_array().unwrap().iter().find(|n| n.get("spread").is_some()).unwrap();
    let written = takes["spread"]["inputs"].as_array().unwrap();
    let previous: Vec<_> = written.iter().filter(|input| input["previous"] == true).collect();
    assert!(!previous.is_empty(), "{takes}");
    for input in written {
        let shown = node(body, &input["id"]).or_else(|| node(&graph, &input["id"]));
        assert!(shown.is_some(), "{input}: {graph}");
    }
}

// Regression: equal per-writer calls share their result between loops, whose
// own spreads differ by a column that the calls never read.
#[test]
fn loops_that_share_a_spread_call_each_read_their_own_spread() {
    let writers = "let a = [{ x: 1.5, y: 1 }]\nlet b = [{ x: 2.5, y: 2 }]\n";
    let looped = |name: &str, max: u32, spread: &str| {
        format!(
            "let {name} = loop(max_iters = {max}) {{\n  let both = {spread}\n  let takes = describe(both.x)\n  return takes\n}}\n"
        )
    };
    let (wide, narrow) = ("[...a, ...b]", "[...a, ...b] pick { x }");
    let [one, two] = [looped("one", 2, wide), looped("two", 3, narrow)];
    let outer = format!("let clips = {wide}\nlet top = describe(clips.x)\n");
    for source in [format!("{one}{two}"), format!("{two}{one}"), format!("{outer}{one}{two}")] {
        let graph = main(&format!("{writers}{source}"));
        let mut results = BTreeSet::new();
        let mut spreads = BTreeSet::new();
        for table in ["main.tlane:one", "main.tlane:two"] {
            let body = &rows(&graph, table)["body"];
            let nodes = body["nodes"].as_array().unwrap();
            let takes = nodes.iter().find(|n| n.get("spread").is_some()).unwrap_or_else(|| panic!("{body}"));
            let both = rows(body, &format!("{table}.both"));
            for input in takes["spread"]["inputs"].as_array().unwrap() {
                assert_eq!(input["id"], both["id"], "{table}: {source}");
            }
            results.insert(takes["id"].to_string());
            spreads.insert(both["id"].to_string());
        }
        assert_eq!((results.len(), spreads.len()), (1, 2), "{graph}");
    }
}

#[test]
fn a_view_that_supplies_two_arguments_is_listed_once() {
    let source = format!("from \"pair.py\" import pair\n{WRITERS}let takes = pair(clips.x, clips.x)\n");
    let pair = "def pair(x: float, y: float) -> float: return x + y\n";
    let graph = graph(&[("pair.py", pair), ("main.tlane", &source)]);
    let views = &rows(&graph, "main.tlane:takes")["spread"]["views"];
    assert_eq!(views.as_array().unwrap().len(), 1, "{graph}");
    assert_eq!(listed(views), ids(&graph["nodes"], "SQL"));
}

// Regression: both spreads are visible to both loops, so only the loop that
// has a call tells which one the call reads.
#[test]
fn loops_that_share_a_spread_call_each_read_their_own_module_spread() {
    let writers = "let a = [{ x: 1.5, y: 1 }]\nlet b = [{ x: 2.5, y: 2 }]\nlet wide = [...a, ...b]\nlet narrow = [...a, ...b] pick { x }\n";
    let looped = |name: &str, max: u32, spread: &str| {
        format!(
            "let {name} = loop(max_iters = {max}) {{\n  let takes = describe({spread}.x)\n  return takes\n}}\n"
        )
    };
    let [one, two] = [looped("one", 2, "wide"), looped("two", 3, "narrow")];
    let top = "let top = describe(narrow.x)\n";
    for source in [format!("{one}{two}{top}"), format!("{top}{two}{one}")] {
        let graph = main(&format!("{writers}{source}"));
        let takes = |table: &str| {
            let nodes = rows(&graph, table)["body"]["nodes"].as_array().unwrap();
            nodes.iter().find(|n| n.get("spread").is_some()).unwrap()
        };
        let calls = [(takes("main.tlane:one"), "wide"), (takes("main.tlane:two"), "narrow")];
        for (takes, spread) in calls.into_iter().chain([(rows(&graph, "main.tlane:top"), "narrow")]) {
            assert_eq!(takes["id"], calls[0].0["id"]);
            for input in takes["spread"]["inputs"].as_array().unwrap() {
                let read = &rows(&graph, &format!("main.tlane:{spread}"))["id"];
                assert_eq!(&input["id"], read, "{spread}: {source}");
            }
        }
    }
}
