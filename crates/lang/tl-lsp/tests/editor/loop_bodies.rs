//! Places of the bindings and operations in a loop's body.
use super::{at, fixtures};
use serde_json::{Value, json};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

fn graph(source: &str) -> Value {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", source);
    fs.add(
        "ops.py",
        "def double(x: int) -> int: return 2 * x\ndef inc(x: int) -> int: return x + 1\ndef pair(x: int) -> tuple[int, int]: return x, x\ndef login(x: int, token: str) -> int: return x\n",
    );
    tl_lsp::Editor::default()
        .request(&mut Frontend::new(fixtures::no_sql), &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap()
}

fn body(graph: &Value) -> &Value {
    &graph["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "Loop").unwrap()["body"]
}

fn item<'a>(list: &'a Value, key: &str, value: &Value) -> &'a Value {
    list.as_array().unwrap().iter().find(|x| x[key] == *value).unwrap_or_else(|| panic!("{value} in {list}"))
}

/// The start of the `nth` occurrence of `word` in the line that starts with `line`.
fn place(source: &str, line: &str, word: &str, nth: usize) -> Value {
    let row = source.lines().position(|l| l.trim_start().starts_with(line)).unwrap();
    let col = source.lines().nth(row).unwrap().match_indices(word).nth(nth).unwrap().0;
    json!({"line": row, "character": col})
}

const COLUMNS: &str = r#"from "ops.py" import double, inc, pair
let start = [5]
let ramp = loop(max_iters = 2) {
  let late = base extend { again = inc(late.first) }
  let state = [...start, ...next_val]
  let base = double(state.value) extend {
    first = inc(base.value)
    // second and third
    (second, third) = pair(base.first)
  }
  let next_val = double(base.first)
  return next_val
}
"#;

#[test]
fn extended_columns_have_their_own_places() {
    let graph = graph(COLUMNS);
    let body = body(&graph);
    let base = item(&body["tables"], "local", &json!("base"));
    for (column, line) in [("first", "first ="), ("second", "(second"), ("third", "(second")] {
        let start = place(COLUMNS, line, column, 0);
        let range = &base["fields"][column];
        assert_eq!(range["start"], start, "{column}: {base}");
        let end = start["character"].as_u64().unwrap() + column.len() as u64;
        assert_eq!(range["end"]["character"], end);
        let producer = item(&body["nodes"], "id", &base["columns"][column]["node"]);
        assert_eq!(producer["range"]["start"]["line"], start["line"], "{producer}");
    }
    // As at module level, other columns are where their table is.
    assert_eq!(base["fields"]["value"], base["range"]);
    let late = item(&body["tables"], "local", &json!("late"));
    assert_eq!(late["fields"]["again"]["start"], place(COLUMNS, "let late", "again", 0));
    // `late` comes first and has the same rows, which `base` makes.
    let rows = item(&body["nodes"], "id", &late["row"]["node"]);
    assert_eq!(rows["range"], base["range"], "{rows}");
}

#[test]
fn bindings_keep_their_order_and_names_past_ten_and_beside_scalars_and_secrets() {
    let mut source = "from \"ops.py\" import double, login\nlet start = [5]\nlet ramp = loop(max_iters = 2) {\n  let rate = 3\n  let token = secret(\"TOKEN\")\n  let state = [...start, ...v9]\n  let v0 = login(state.value, token = token)\n".to_owned();
    let mut expected = vec!["rate".to_owned(), "state".into(), "v0".into()];
    for i in 1..10 {
        source += &format!("  let v{i} = double(v{}.value)\n", i - 1);
        expected.push(format!("v{i}"));
    }
    source += "  return v9\n}\n";
    let graph = graph(&source);
    let tables = body(&graph)["tables"].as_array().unwrap();
    assert_eq!(tables.iter().map(|t| t["local"].as_str().unwrap()).collect::<Vec<_>>(), expected);
    for (port, (table, name)) in tables.iter().zip(&expected).enumerate() {
        assert_eq!(table["port"], port.to_string());
        assert_eq!(table["range"]["start"], place(&source, &format!("let {name} "), name, 0), "{table}");
    }
}

#[test]
fn a_loop_keeps_its_names_when_extended_projected_or_returned() {
    let written = "loop(max_iters = 2) until next.value > 9 {\n  let state = [...start, ...next]\n  let next = double(state.value)\n  return next\n}";
    for (statement, prefix) in [
        (format!("let ramp = {written} extend {{ more = double(ramp.value) }}"), "ramp"),
        (format!("let ramp = {written} pick {{ value as last }}"), "ramp"),
        (format!("fn climb(start) {{\nreturn {written}\n}}\nlet ramp = climb(start)"), "climb"),
    ] {
        let source = format!("from \"ops.py\" import double\nlet start = [5]\n{statement}\n");
        let graph = graph(&source);
        let body = body(&graph);
        for local in ["state", "next"] {
            let table = item(&body["tables"], "local", &json!(local));
            assert_eq!(table["name"], format!("main.tlane:{prefix}.{local}"));
            assert_eq!(table["range"]["start"], place(&source, &format!("let {local}"), local, 0));
        }
        assert_eq!(body["until"], "next.value > 9");
    }
}

#[test]
fn a_call_that_computes_several_columns_is_at_the_first_as_written() {
    let source = "from \"ops.py\" import double, pair\nlet start = [5]\nlet ramp = loop(max_iters = 2) {\n  let state = [...start, ...next]\n  let next = double(state.value)\n  let both = next extend { (z, a) = pair(next.value) } pick { a, z }\n  return next\n}\n";
    let graph = graph(source);
    let call = item(&body(&graph)["nodes"], "name", &json!("pair"));
    assert_eq!(call["range"]["start"], place(source, "let both", "z", 0), "{call}");
}

const CALLS: &str = r#"from "ops.py" import double, inc
let start = [5]
fn stage(rows) {
  let twice = double(rows.value)
  return inc(twice.value)
}
fn climb(rows) {
  let ramp = loop(max_iters = 2) {
    let state = [...rows, ...grown]
    let grown = stage(state)
    return grown
  }
  return ramp
}
"#;

/// (function, call line, body line) for each frame, outermost first.
fn chain(node: &Value) -> Vec<(&str, u64, u64)> {
    let line = |at: &Value| at["range"]["start"]["line"].as_u64().unwrap();
    let frames = node["expansion"].as_array().map(Vec::as_slice).unwrap_or_default();
    frames.iter().map(|f| (f["function"].as_str().unwrap(), line(&f["call"]), line(&f["body"]))).collect()
}

#[test]
fn a_call_in_a_loop_has_its_chain_after_the_calls_around_the_loop() {
    let graph = graph(&format!("{CALLS}let top = climb(start)\n"));
    let looped = graph["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "Loop").unwrap();
    assert_eq!(chain(looped), [("climb", 14, 7)]);
    let nodes = &looped["body"]["nodes"];
    // What the loop's body computes itself has the chain of the loop.
    assert_eq!(item(nodes, "kind", &json!("Union"))["expansion"], looped["expansion"]);
    for (name, line) in [("double", 3), ("inc", 4)] {
        let node = item(nodes, "name", &json!(name));
        assert_eq!(chain(node), [("climb", 14, 7), ("stage", 9, line)], "{node}");
    }
}

#[test]
fn a_call_in_a_module_level_loop_has_only_its_own_chain() {
    let source = r#"from "ops.py" import double
import "lib.tlane" as lib
let start = [5]
let ramp = loop(max_iters = 2) {
  let state = [...start, ...grown]
  let grown = lib.stage(state)
  return grown
}
"#;
    // No other request reads the module that only the body calls.
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", source);
    fs.add("lib.tlane", "from \"ops.py\" import double\nfn stage(rows) {\n  return double(rows.value)\n}\n");
    fs.add("ops.py", "def double(x: int) -> int: return 2 * x\n");
    let mut compiler = Frontend::new(fixtures::no_sql);
    for path in ["main.tlane", ""] {
        let graph = tl_lsp::Editor::default()
            .request(&mut compiler, &fs, path, "tensorlane/graph", &at(0, 0))
            .unwrap();
        let nodes = &body(&graph)["nodes"];
        assert!(item(nodes, "kind", &json!("Union")).get("expansion").is_none());
        let call = item(nodes, "name", &json!("double"));
        assert_eq!(chain(call), [("stage", 5, 2)]);
        assert_eq!(call["expansion"][0]["call"]["file"], "main.tlane");
        assert_eq!(call["expansion"][0]["body"]["file"], "lib.tlane");
    }
}
