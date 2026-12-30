//! Loop bodies in the editor's lineage graph.
use super::fixtures;
use serde_json::{Value, json};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const SOURCE: &str = r#"from "ops.py" import largest, double
let start = [5]
let ramp = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = largest(state.value group all)
  let next_val = double(current.value)
  return current
}
"#;

const NESTED: &str = r#"from "ops.py" import largest, double
let start = [5]
let outer = loop(max_iters = 2) {
  let acc = [...start, ...grown]
  let inner = loop(max_iters = 3) {
    let s = [...acc, ...next]
    let next = double(s.value)
    return next
  }
  let grown = largest(inner.value group all)
  return grown
}
"#;

fn graph(source: &str) -> Value {
    let graph = request(source).unwrap();
    resolved(&graph["nodes"], &[]);
    graph
}

fn files(source: &str) -> InMemoryVfs {
    let mut fs = InMemoryVfs::default();
    fs.add(
        "ops.py",
        "def largest(xs: list[int]) -> int: return max(xs)\ndef double(x: int) -> int: return 2 * x\n",
    );
    fs.add("main.tlane", source);
    fs
}

fn request(source: &str) -> tl_core::Result<Value> {
    let fs = files(source);
    let params =
        json!({"textDocument":{"uri":"file:///workspace/main.tlane"},"position":{"line":0,"character":0}});
    tl_lsp::Editor::default().request(
        &mut Frontend::new(fixtures::no_sql),
        &fs,
        "main.tlane",
        "tensorlane/graph",
        &params,
    )
}

fn find<'a>(list: &'a Value, key: &str, value: &str) -> &'a Value {
    list.as_array()
        .unwrap()
        .iter()
        .find(|x| x[key] == value)
        .unwrap_or_else(|| panic!("{key}={value} in {list}"))
}

fn names(list: &Value, key: &str) -> Vec<String> {
    list.as_array().unwrap().iter().map(|x| x[key].as_str().unwrap().to_owned()).collect()
}

#[test]
fn module_level_output_keeps_its_tables_and_nodes() {
    let graph = graph(SOURCE);
    let tables = names(&graph["tables"], "name");
    assert_eq!(tables, ["main.tlane:ramp", "main.tlane:ramp.current", "main.tlane:start"], "{graph}");
    let start = &find(&graph["tables"], "name", "main.tlane:start")["row"]["node"];
    let ramp = &find(&graph["tables"], "name", "main.tlane:ramp")["row"]["node"];
    let mut ids = names(&graph["nodes"], "id");
    ids.sort();
    let mut expected = vec![start.as_str().unwrap().to_owned(), ramp.as_str().unwrap().to_owned()];
    expected.sort();
    assert_eq!(ids, expected);
    let node = find(&graph["nodes"], "id", ramp.as_str().unwrap());
    assert_eq!(
        (node["kind"].clone(), node["max_iters"].clone(), node["steps"].clone()),
        (json!("Loop"), json!(6), json!(4))
    );
    assert_eq!(node["tables"], json!(["main.tlane:ramp", "main.tlane:ramp.current"]));
}

#[test]
fn loop_body_lists_bindings_operations_feedback_and_exports() {
    let graph = graph(SOURCE);
    let start = find(&graph["tables"], "name", "main.tlane:start")["row"]["node"].clone();
    let ramp = &find(&graph["nodes"], "kind", "Loop")["body"];
    assert_eq!(ramp["until"], "current.value >= 20");
    let tables = &ramp["tables"];
    assert_eq!(
        names(tables, "name"),
        ["main.tlane:ramp.state", "main.tlane:ramp.current", "main.tlane:ramp.next_val"]
    );
    let state = find(tables, "local", "state");
    assert_eq!(state["range"]["start"], json!({"line":3,"character":6}), "{state}");
    assert_eq!(state["file"], "main.tlane");
    assert_eq!(
        find(tables, "local", "current")["exports"],
        json!(["main.tlane:ramp", "main.tlane:ramp.current"])
    );
    assert_eq!(state["exports"], json!([]));
    // The placeholder for the previous snapshot is not a node of its own.
    let nodes = &ramp["nodes"];
    assert_eq!(nodes.as_array().unwrap().len(), 3, "{nodes}");
    assert!(nodes.as_array().unwrap().iter().all(|n| n["kind"] != "Input"), "{nodes}");
    let largest = find(nodes, "name", "largest");
    assert_eq!(largest["tables"], json!(["main.tlane:ramp.current"]));
    assert_eq!(largest["range"]["start"], json!({"line":4,"character":6}));
    // `current` reads the previous iteration of `state`, seeded by `start`.
    let read = largest["inputs"].as_array().unwrap().iter().find(|i| i["previous"] == true).unwrap();
    assert_eq!(read["id"], state["row"]["node"], "{largest}");
    let union = find(nodes, "kind", "Union");
    let sources = union["inputs"].as_array().unwrap().iter().map(|i| i["id"].clone()).collect::<Vec<_>>();
    assert!(sources.contains(&start), "the union reads the outer seed directly: {union}");
    assert!(union["inputs"].as_array().unwrap().iter().all(|i| i.get("previous").is_none()));
    let feedback = &ramp["feedback"][0];
    assert_eq!(feedback["table"], "main.tlane:ramp.state");
    assert_eq!(feedback["seed"]["node"], start, "{feedback}");
}

#[test]
fn a_nested_loop_is_an_error() {
    let error = request(NESTED).unwrap_err().to_string();
    assert!(error.contains("loop outer contains another loop"), "{error}");
}

/// Every input and seed names a node of its own body or the module graph.
fn resolved(nodes: &Value, enclosing: &[String]) {
    let mut known = enclosing.to_vec();
    known.extend(names(nodes, "id"));
    for node in nodes.as_array().unwrap() {
        for input in node["inputs"].as_array().unwrap() {
            assert!(known.contains(&input["id"].as_str().unwrap().to_owned()), "{input} in {node}");
        }
        if let Some(body) = node.get("body") {
            resolved(&body["nodes"], &known);
            let inner = [known.clone(), names(&body["nodes"], "id")].concat();
            for feedback in body["feedback"].as_array().unwrap() {
                let seed = feedback["seed"]["node"].as_str().unwrap().to_owned();
                assert!(inner.contains(&seed), "{feedback}");
            }
        }
    }
}

#[test]
fn body_names_come_only_from_a_source_with_as_many() {
    let code = Frontend::new(fixtures::no_sql).compile(&files(SOURCE)).unwrap();
    let ramp = &code.names.tables["main.tlane:ramp"].row.node;
    let names = |text: &str| tl_lsp::loop_names(&code, &|_| Ok(text.to_owned()), ramp).unwrap();
    assert_eq!(names(SOURCE).into_values().collect::<Vec<_>>(), ["state", "current", "next_val"]);
    let changed = SOURCE.replace("  let state", "  let extra = double(start.value)\n  let state");
    assert!(names(&changed).is_empty(), "each name would stand for the result before it");
}
