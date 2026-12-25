//! Editor features for names unpacked from a loop's return tuple.
use super::fixtures;
use serde_json::{Value, json};
use tl_lang::Frontend;
use tl_lsp::{Editor, capabilities};
use tl_source::InMemoryVfs;

const SOURCE: &str = r#"from "ops.py" import largest, double
let start = [5]
let (current, state) = loop(max_iters = 3) {
  let state = [...start, ...next_val]
  let current = largest(state.value group all)
  let next_val = double(current.value)
  return (current, state)
}
let doubled = double(current.value)
tune state { keep_checkpoints = 2 }"#;

fn files() -> InMemoryVfs {
    let mut fs = InMemoryVfs::default();
    fs.add(
        "ops.py",
        "def largest(xs: list[int]) -> int: return max(xs)\ndef double(x: int) -> int: return 2 * x\n",
    );
    fs.add("main.tlane", SOURCE);
    fs
}

// Checked requests, so hovers and hints carry the compiled schemas.
fn query(fs: &InMemoryVfs, method: &str, params: Value) -> Value {
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    editor.request(&mut compiler, fs, "main.tlane", "textDocument/diagnostic", &json!({})).unwrap();
    editor.request(&mut compiler, fs, "main.tlane", method, &params).unwrap()
}

fn at(line: usize, character: usize) -> Value {
    json!({"textDocument":{"uri":"file:///workspace/main.tlane"},"position":{"line":line,"character":character}})
}

#[test]
fn hover_and_definition_reach_the_unpacked_declaration() {
    let fs = files();
    assert_eq!(query(&fs, "textDocument/diagnostic", json!({}))["items"], json!([]));
    // `current` in `double(current.value)` on line 8 and `state` in the tune rule.
    for (line, col, name, start) in [(8, 22, "current", 5), (9, 6, "state", 14)] {
        let def = query(&fs, "textDocument/definition", at(line, col));
        assert_eq!(def["range"]["start"], json!({"line":2,"character":start}), "{name}: {def}");
        for (l, c) in [(line, col), (2, start + 1)] {
            let hover = query(&fs, "textDocument/hover", at(l, c));
            let text = hover["contents"]["value"].as_str().unwrap_or_default();
            assert!(text.contains(name) && text.contains("value"), "{name} at {l}:{c}: {hover}");
        }
    }
}

#[test]
fn unpacked_names_are_tables_with_type_hints() {
    let fs = files();
    let tokens = query(&fs, "textDocument/semanticTokens/full", json!({}));
    let legend = &capabilities()["semanticTokensProvider"]["legend"]["tokenTypes"];
    let (mut line, mut col) = (0, 0);
    let mut kinds = vec![];
    for chunk in tokens["data"].as_array().unwrap().as_chunks::<5>().0 {
        let n = |i: usize| chunk[i].as_u64().unwrap() as usize;
        line += n(0);
        col = if n(0) > 0 { n(1) } else { col + n(1) };
        if line == 2 {
            kinds.push((col, legend[n(3)].as_str().unwrap().to_owned()));
        }
    }
    for start in [5, 14] {
        assert!(kinds.contains(&(start, "table".into())), "{start}: {kinds:?}");
    }
    let hints = query(&fs, "textDocument/inlayHint", json!({}));
    let declared = hints.as_array().unwrap().iter().filter(|h| h["position"]["line"] == 2).count();
    assert_eq!(declared, 2, "{hints}");
}

#[test]
fn graph_names_the_loop_as_producer_of_every_unpacked_table() {
    let fs = files();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let graph = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap();
    let tables = graph["tables"].as_array().unwrap();
    assert!(tables.iter().all(|t| !t["name"].as_str().unwrap().contains('$')), "{graph}");
    let row = |name: &str| tables.iter().find(|t| t["name"] == name).unwrap()["row"].clone();
    let (current, state) = (row("main.tlane:current"), row("main.tlane:state"));
    assert_eq!(current["node"], state["node"]);
    assert_ne!(current["port"], state["port"]);
    let nodes = graph["nodes"].as_array().unwrap();
    let producer = nodes.iter().find(|n| n["id"] == current["node"]).unwrap();
    assert_eq!(producer["kind"], "Loop");
    let owners = producer["tables"].as_array().unwrap();
    for name in ["main.tlane:current", "main.tlane:state"] {
        assert!(owners.iter().any(|t| t == name), "{name}: {producer}");
    }
}

#[test]
fn an_unpacked_loop_keeps_its_body_in_the_graph() {
    // The Workbench draws a loop's body inside its box; unpacking must not drop it.
    let fs = files();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let graph = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap();
    let nodes = graph["nodes"].as_array().unwrap();
    let looped = nodes.iter().find(|n| n["kind"] == "Loop").unwrap();
    let body = &looped["body"];
    assert!(body["nodes"].as_array().is_some_and(|n| !n.is_empty()), "{looped}");
}

#[test]
fn a_loop_body_operation_resolves_to_its_definition() {
    // The Workbench marks the Python `def` of every operation, loop bodies included.
    let fs = files();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let graph = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap();
    let looped = graph["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "Loop").unwrap();
    let largest =
        looped["body"]["nodes"].as_array().unwrap().iter().find(|n| n["name"] == "largest").unwrap();
    let op = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/operation", &json!({"node": largest["id"]}))
        .unwrap();
    assert_eq!(op["definition"]["file"], "ops.py", "{op}");
    assert_eq!(op["definition"]["line"], 1, "{op}");
}
