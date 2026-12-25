//! `tensorlane/graph` expansion chains: where each node of an expanded fn sits
//! in the fn body, from the compiler's own source map.
use super::{at, fixtures};
use serde_json::Value;
use std::collections::BTreeMap as Map;
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const OPS: &str = "def twice(x: int) -> int: return 2*x\ndef total(x: list[int]) -> int: return sum(x)\n";

// `{gap}` moves the fn bodies and every call down without changing meaning.
fn program(gap: &str) -> String {
    format!(
        r#"from "ops.py" import twice, total
let samples = [1, 2]
let other = [3, 4]
let third = [5, 6]
{gap}fn stage(rows) {{
  let doubled = twice(rows.value) extend {{
    scaled = twice(doubled.value)
  }}
  let summary = total(doubled.scaled group all)
  return (doubled, summary)
}}
fn outer(rows) {{
  let (inner_rows, inner_summary) = stage(rows)
  return inner_summary
}}
{gap}let (a_rows, a_summary) = stage(samples)
let (b_rows, b_summary) = stage(other)
let nested = outer(third)
"#
    )
}

fn graph(source: &str) -> Value {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", source);
    fs.add("ops.py", OPS);
    let mut compiler = Frontend::new(fixtures::no_sql);
    tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap()
}

fn line(location: &Value) -> u64 {
    assert_eq!(location["file"], "main.tlane", "{location}");
    location["range"]["start"]["line"].as_u64().unwrap()
}

/// (function, call line, body line) for each frame, outermost first.
fn chain(item: &Value) -> Vec<(String, u64, u64)> {
    let frames = item["expansion"].as_array().map(Vec::as_slice).unwrap_or_default();
    frames
        .iter()
        .map(|f| (f["function"].as_str().unwrap().into(), line(&f["call"]), line(&f["body"])))
        .collect()
}

/// Nodes whose outermost call is on `call`, keyed by innermost body line.
fn expanded(graph: &Value, call: u64) -> Map<u64, &Value> {
    let nodes = graph["nodes"].as_array().unwrap();
    let found = nodes.iter().filter(|n| chain(n).first().is_some_and(|f| f.1 == call));
    found.map(|n| (chain(n).last().unwrap().2, n)).collect()
}

fn table<'a>(graph: &'a Value, name: &str) -> &'a Value {
    let tables = graph["tables"].as_array().unwrap();
    tables.iter().find(|t| t["name"] == format!("main.tlane:{name}")).unwrap()
}

#[test]
fn each_inner_node_carries_its_body_statement_and_the_call_site() {
    let graph = graph(&program(""));
    let first = expanded(&graph, 15);
    assert_eq!(first.keys().copied().collect::<Vec<_>>(), [5, 6, 8], "{graph}");
    for (body, node) in &first {
        assert_eq!(chain(node), [("stage".into(), 15, *body)]);
        // The existing range still names the outermost call site.
        assert_eq!(node["range"]["start"]["line"], 15, "{node}");
    }
    assert_eq!(first[&5]["name"], "twice");
    assert_eq!(first[&8]["name"], "total");
    assert_eq!(chain(table(&graph, "a_rows")), [("stage".into(), 15, 5)]);
    assert_eq!(chain(table(&graph, "a_summary")), [("stage".into(), 15, 8)]);
    // Top-level statements are not expansions.
    assert!(table(&graph, "samples").get("expansion").is_none());
    let input = graph["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "Input").unwrap();
    assert!(input.get("expansion").is_none());
}

#[test]
fn an_extend_column_in_the_body_is_located_at_its_own_line() {
    let graph = graph(&program(""));
    let column = expanded(&graph, 15)[&6];
    let row = expanded(&graph, 15)[&5];
    assert_eq!(column["name"], "twice");
    assert!(column["inputs"].as_array().unwrap().iter().any(|i| i["id"] == row["id"]), "{column}");
    let body = &column["expansion"][0]["body"]["range"];
    assert_eq!(body["start"], serde_json::json!({"line":6,"character":4}));
    assert_eq!(body["end"], serde_json::json!({"line":6,"character":33}));
    let call = &column["expansion"][0]["call"]["range"];
    assert_eq!(call["start"], serde_json::json!({"line":15,"character":4}));
}

#[test]
fn two_calls_of_one_fn_share_body_ranges_but_not_nodes_or_call_sites() {
    let graph = graph(&program(""));
    let (a, b) = (expanded(&graph, 15), expanded(&graph, 16));
    assert_eq!(a.keys().collect::<Vec<_>>(), b.keys().collect::<Vec<_>>());
    for (body, node) in &a {
        let other = b[body];
        assert_ne!(node["id"], other["id"]);
        assert_eq!(node["expansion"][0]["body"], other["expansion"][0]["body"]);
        assert_ne!(node["expansion"][0]["call"], other["expansion"][0]["call"]);
    }
    assert_eq!(chain(table(&graph, "b_summary")), [("stage".into(), 16, 8)]);
}

#[test]
fn a_nested_fn_call_yields_the_chain_from_the_outermost_call() {
    let graph = graph(&program(""));
    let nested = expanded(&graph, 17);
    assert_eq!(nested.keys().copied().collect::<Vec<_>>(), [5, 6, 8], "{graph}");
    for (body, node) in &nested {
        assert_eq!(chain(node), [("outer".into(), 17, 12), ("stage".into(), 12, *body)]);
    }
    assert_eq!(chain(table(&graph, "nested")), [("outer".into(), 17, 12), ("stage".into(), 12, 8)]);
}

#[test]
fn moving_fn_bodies_and_calls_changes_spans_but_never_operation_identity() {
    let identity = |graph: &Value| {
        let nodes = graph["nodes"].as_array().unwrap().iter();
        nodes.map(|n| (n["id"].to_string(), n["op_hash"].to_string())).collect::<Map<_, _>>()
    };
    let (before, after) = (graph(&program("")), graph(&program("\n\n\n")));
    assert_eq!(identity(&before), identity(&after));
    assert_eq!(identity(&before).len(), before["nodes"].as_array().unwrap().len());
    // The spans did move: the same nodes now report shifted lines.
    assert_eq!(expanded(&after, 21).keys().copied().collect::<Vec<_>>(), [8, 9, 11]);
}

#[test]
fn one_editor_session_reports_moved_spans_after_an_edit() {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", program(""));
    fs.add("ops.py", OPS);
    let mut editor = tl_lsp::Editor::default();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut request =
        |fs: &InMemoryVfs| editor.request(&mut compiler, fs, "main.tlane", "tensorlane/graph", &at(0, 0));
    assert_eq!(expanded(&request(&fs).unwrap(), 15).keys().copied().collect::<Vec<_>>(), [5, 6, 8]);
    // Spans compare equal by design, so this proves the session does not
    // reuse a compilation of the previous layout.
    fs.add("main.tlane", program("\n\n\n"));
    assert_eq!(expanded(&request(&fs).unwrap(), 21).keys().copied().collect::<Vec<_>>(), [8, 9, 11]);
}

#[test]
fn a_fn_from_another_module_locates_its_body_there_including_a_returned_call() {
    let mut fs = InMemoryVfs::default();
    let lib = "from \"ops.py\" import twice, total\nfn summed(rows) {\n  let doubled = twice(rows.value)\n  return total(doubled.value group all)\n}\n";
    fs.add("lib.tlane", lib);
    fs.add(
        "main.tlane",
        "import \"lib.tlane\" as lib\nlet samples = [1, 2]\nlet result = lib.summed(samples)\n",
    );
    fs.add("ops.py", OPS);
    let mut compiler = Frontend::new(fixtures::no_sql);
    let graph = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap();
    let nodes = graph["nodes"].as_array().unwrap();
    let frame = |name: &str| {
        let node = nodes.iter().find(|n| n["name"] == name).unwrap();
        let frames = node["expansion"].as_array().unwrap();
        assert_eq!(frames.len(), 1, "{node}");
        let frame = &frames[0];
        assert_eq!(
            (&frame["function"], &frame["call"]["file"], &frame["body"]["file"]),
            (&"summed".into(), &"main.tlane".into(), &"lib.tlane".into())
        );
        assert_eq!(frame["call"]["range"]["start"]["line"], 2);
        frame["body"]["range"].clone()
    };
    assert_eq!(frame("twice")["start"]["line"], 2);
    // A call written directly in `return` is located at the return expression.
    assert_eq!(frame("total")["start"], serde_json::json!({"line":3,"character":9}));
    assert_eq!(table(&graph, "result")["expansion"][0]["body"]["range"]["start"]["line"], 3);
}
