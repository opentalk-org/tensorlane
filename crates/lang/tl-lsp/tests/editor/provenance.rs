//! What `tensorlane/graph` tells about the source beyond the executed graph:
//! scalars folded into SQL and the names that fn bodies give to operations.
use super::at;
use serde_json::{Value, json};
use tl_core::Map;
use tl_graph::{Field, Schema, TypeSpec};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const OPS: &str = "from ._types import Pair\ndef pair(x: int) -> Pair: return Pair(x, x)\ndef twice(x: int) -> int: return 2*x\ndef total(x: list[int]) -> int: return sum(x)\n";

fn project(files: &[(&str, &str)]) -> InMemoryVfs {
    let mut fs = InMemoryVfs::default();
    fs.add("types.tlane", "type Pair { low: int, high: int }\n");
    fs.add("ops/leaf.py", OPS);
    for (file, text) in files {
        fs.add(file, *text);
    }
    for (file, text) in tl_lang::generate(&fs).unwrap() {
        fs.add(&file, text);
    }
    fs
}

/// Each query returns `x: int`.
fn frontend() -> Frontend<impl tl_lang::SqlLogicalValidator> {
    Frontend::new(|_: &str, _: &Map<String, Schema>| Ok(vec![Field::new("x", TypeSpec::Int)]))
}

/// The graph of `path` in a project of these files.
fn graph_of(files: &[(&str, &str)], path: &str) -> Value {
    let mut editor = tl_lsp::Editor::default();
    editor.request(&mut frontend(), &project(files), path, "tensorlane/graph", &at(0, 0)).unwrap()
}

fn graph(source: &str) -> Value {
    graph_of(&[("main.tlane", source)], "main.tlane")
}

fn row<'a>(graph: &'a Value, table: &str) -> &'a Value {
    let tables = graph["tables"].as_array().unwrap();
    let found = tables.iter().find(|t| t["name"] == table).unwrap_or_else(|| panic!("{table}: {graph}"));
    &found["row"]["node"]
}

fn node<'a>(nodes: &'a Value, id: &Value) -> &'a Value {
    nodes.as_array().unwrap().iter().find(|n| n["id"] == *id).unwrap()
}

/// The inputs of a node that are folded scalars.
fn scalars(node: &Value) -> Vec<&Value> {
    let inputs = node["inputs"].as_array().unwrap().iter();
    inputs.filter(|input| input["slot"].as_str().unwrap().starts_with("scalar:")).collect()
}

fn scalar(slot: usize, id: &Value) -> Value {
    json!({"id":id,"port":"","column":"value","ordinal":0,"slot":format!("scalar:{slot}")})
}

#[test]
fn a_scalar_in_a_query_is_a_shown_input_that_changes_nothing() {
    let program = |low: &str| {
        format!(
            "let rows = [{{ x: 1 }}]\nlet low = 5\nlet high = 9\nlet kept = sql`SELECT x FROM ${{rows}} WHERE x >= {low} AND x < ${{high}} AND x <> {low}`\n"
        )
    };
    let (bound, literal) = (graph(&program("${low}")), graph(&program("5")));
    let query = |graph: &Value| node(&graph["nodes"], row(graph, "main.tlane:kept")).clone();
    let (mut bound_query, mut literal_query) = (query(&bound), query(&literal));
    let [low, high] = ["low", "high"].map(|name| row(&bound, &format!("main.tlane:{name}")));
    assert_eq!(scalars(&bound_query), [&scalar(0, low), &scalar(1, high)]);
    assert_eq!(scalars(&literal_query), [&scalar(0, high)]);
    // The identity, the query and its inputs are those of the literal.
    for query in [&mut bound_query, &mut literal_query] {
        let inputs = query["inputs"].as_array_mut().unwrap();
        inputs.retain(|input| !input["slot"].as_str().unwrap().starts_with("scalar:"));
        assert!(!inputs.is_empty());
        query["range"].take();
    }
    assert_eq!(bound_query, literal_query);
}

#[test]
fn an_imported_scalar_is_in_the_graph_of_a_file_whose_query_folds_it() {
    let data = "let low = 5\nlet unused = 6\n";
    let query = "sql`SELECT x FROM ${rows} WHERE x >= ${data.low}`";
    // `main.tlane` cannot name the scalar that the fn of `lib.tlane` folds.
    let lib = format!("import \"data.tlane\" as data\nfn above(rows) {{ return {query} }}\n");
    let head = "import \"lib.tlane\" as lib\nlet rows = [{ x: 1 }]\n";
    let called = format!("{head}let kept = lib.above(rows)\n");
    let looped =
        format!("{head}let out = loop(max_iters = 2) {{\n  let kept = lib.above(rows)\n  return kept\n}}\n");
    let direct = format!("import \"data.tlane\" as data\nlet rows = [{{ x: 1 }}]\nlet kept = {query}\n");
    for (main, path) in
        [(&called, "main.tlane"), (&looped, "main.tlane"), (&direct, "main.tlane"), (&called, "")]
    {
        let graph = graph_of(&[("data.tlane", data), ("lib.tlane", &lib), ("main.tlane", main)], path);
        let low = row(&graph, "data.tlane:low");
        assert_eq!(node(&graph["nodes"], low)["tables"][0], "data.tlane:low");
        let mut nodes = graph["nodes"].as_array().unwrap().iter();
        let nodes = nodes.find_map(|n| n.pointer("/body/nodes")).unwrap_or(&graph["nodes"]);
        let query = nodes.as_array().unwrap().iter().find(|n| n["kind"] == "Sql").unwrap();
        assert_eq!(scalars(query), [&scalar(0, low)], "{main}");
    }
}

#[test]
fn a_loop_body_shows_its_own_scalars() {
    let graph = graph(
        "let rows = [{ x: 1 }]\nlet out = loop(max_iters = 2) {\n  let low = 5\n  let kept = sql`SELECT x FROM ${rows} WHERE x >= ${low}`\n  return kept\n}\n",
    );
    let looped = node(&graph["nodes"], row(&graph, "main.tlane:out"));
    let body = &looped["body"];
    let query = body["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "Sql").unwrap();
    assert_eq!(scalars(query), [&scalar(0, row(body, "main.tlane:out.low"))]);
    assert_eq!(query["tables"], json!(["main.tlane:out.kept"]));
    assert!(query.get("binding").is_none());
}

#[test]
fn a_parameter_is_a_scalar_input_only_when_it_is_a_binding() {
    let graph = graph(
        "let rows = [{ x: 1 }]\nlet low = 5\nfn above(x) {\n  let local = 8\n  let picked = sql`SELECT x FROM ${rows} WHERE x >= ${x} AND x < ${local}`\n  return picked\n}\nlet literal = above(7)\nlet bound = above(low)\n",
    );
    let of = |table: &str| scalars(node(&graph["nodes"], row(&graph, table)));
    assert!(of("main.tlane:literal").is_empty());
    assert_eq!(of("main.tlane:bound"), [&scalar(0, row(&graph, "main.tlane:low"))]);
}

const ROWS: &str = "let rows = [{ x: 1 }]\n";
const OVER_LOW: &str = "sql`SELECT x FROM ${rows} WHERE x >= ${low}`";
const OVER_FIVE: &str = "sql`SELECT x FROM ${rows} WHERE x >= 5`";

fn has_table(graph: &Value, name: &str) -> bool {
    graph["tables"].as_array().unwrap().iter().any(|t| t["name"] == name)
}

#[test]
fn an_equal_query_of_another_file_lends_no_scalar() {
    let bound = format!("{ROWS}let low = 5\nlet kept = {OVER_LOW}\n");
    let literal = format!("{ROWS}let kept = {OVER_FIVE}\n");
    let files = [("a.tlane", bound.as_str()), ("b.tlane", literal.as_str())];
    let query = |graph: &Value, table: &str| node(&graph["nodes"], row(graph, table)).clone();
    let (a, b) = (graph_of(&files, "a.tlane"), graph_of(&files, "b.tlane"));
    assert_eq!(query(&a, "a.tlane:kept")["id"], query(&b, "b.tlane:kept")["id"]);
    assert_eq!(scalars(&query(&a, "a.tlane:kept")), [&scalar(0, row(&a, "a.tlane:low"))]);
    assert!(scalars(&query(&b, "b.tlane:kept")).is_empty());
    assert!(!has_table(&b, "a.tlane:low"), "{b}");
    // The whole project shows both files.
    assert_eq!(scalars(&query(&graph_of(&files, ""), "b.tlane:kept")).len(), 1);
}

#[test]
fn an_equal_query_of_a_later_file_does_not_take_the_place_of_an_open_one() {
    // The open file has an equal of the scalar for a reason of its own.
    let literal = format!("{ROWS}let five = 5\nlet kept = {OVER_FIVE}\n");
    let bound = format!("{ROWS}let low = 5\nlet kept = {OVER_LOW}\n");
    let graph = graph_of(&[("a.tlane", &literal), ("z.tlane", &bound)], "a.tlane");
    let query = node(&graph["nodes"], row(&graph, "a.tlane:kept"));
    assert_eq!(query["tables"], json!(["a.tlane:kept", "z.tlane:kept"]));
    assert_eq!((&query["path"], &query["range"]["start"]["line"]), (&json!("a.tlane"), &json!(2)));
    assert!(scalars(query).is_empty(), "{query}");
}

#[test]
fn an_imported_base_is_located_in_its_file_not_at_an_open_extension() {
    let base = format!("{ROWS}let low = 5\nlet kept = {OVER_LOW}\n");
    for file in ["a.tlane", "z.tlane"] {
        let main = format!(
            "import \"{file}\" as lib\nfrom \"ops/leaf.py\" import twice\nlet more = lib.kept extend {{ y = twice(more.x) }}\n"
        );
        let graph = graph_of(&[(file, &base), ("main.tlane", &main)], "main.tlane");
        let query = node(&graph["nodes"], row(&graph, "main.tlane:more"));
        assert_eq!(query["path"], file);
        assert_eq!(scalars(query), [&scalar(0, row(&graph, &format!("{file}:low")))]);
    }
}

#[test]
fn an_imported_query_keeps_the_scalars_of_its_file() {
    let bound = format!("{ROWS}let low = 5\nlet kept = {OVER_LOW}\n");
    let main = "import \"a.tlane\" as a\nlet rows = [1]\n";
    let graph = graph_of(&[("a.tlane", &bound), ("main.tlane", main)], "main.tlane");
    let query = node(&graph["nodes"], row(&graph, "a.tlane:kept"));
    assert_eq!(query["path"], "a.tlane");
    assert_eq!(scalars(query), [&scalar(0, row(&graph, "a.tlane:low"))]);
}

fn looped(steps: usize, body: &str) -> String {
    format!("loop(max_iters = {steps}) {{\n{body}\n  return kept\n}}\n")
}

#[test]
fn a_scalar_of_a_loop_body_shows_no_equal_of_another_file() {
    let main = format!("{ROWS}let out = {}", looped(2, &format!("  let low = 5\n  let kept = {OVER_LOW}")));
    let graph = graph_of(&[("main.tlane", &main), ("other.tlane", "let other = 5\n")], "main.tlane");
    assert!(!has_table(&graph, "other.tlane:other"), "{graph}");
    let body = &node(&graph["nodes"], row(&graph, "main.tlane:out"))["body"];
    let low = row(body, "main.tlane:out.low");
    assert!(graph["nodes"].as_array().unwrap().iter().all(|n| n["id"] != *low));
    assert_eq!(scalars(node(&body["nodes"], row(body, "main.tlane:out.kept"))), [&scalar(0, low)]);
}

#[test]
fn only_the_loop_that_was_written_over_a_scalar_shows_it() {
    let [bound, literal] =
        [(2, OVER_LOW), (3, OVER_FIVE)].map(|(n, q)| looped(n, &format!("  let kept = {q}")));
    let graph = graph(&format!("{ROWS}let low = 5\nlet one = {bound}let two = {literal}"));
    let query = |name: &str| {
        let body = &node(&graph["nodes"], row(&graph, &format!("main.tlane:{name}")))["body"];
        node(&body["nodes"], row(body, &format!("main.tlane:{name}.kept"))).clone()
    };
    let (one, two) = (query("one"), query("two"));
    assert_eq!(one["id"], two["id"]);
    assert_eq!(scalars(&one), [&scalar(0, row(&graph, "main.tlane:low"))]);
    assert!(scalars(&two).is_empty());
}

#[test]
fn a_loop_in_an_imported_fn_shows_its_scalars() {
    let body = looped(2, "  let kept = sql`SELECT x FROM ${rows} WHERE x >= ${data.low}`");
    let lib =
        format!("import \"data.tlane\" as data\nfn refine(rows) {{\n  let out = {body}  return out\n}}\n");
    let main = format!("import \"lib.tlane\" as lib\n{ROWS}let done = lib.refine(rows)\n");
    let graph = graph_of(
        &[("data.tlane", "let low = 5\n"), ("lib.tlane", &lib), ("main.tlane", &main)],
        "main.tlane",
    );
    let body = &node(&graph["nodes"], row(&graph, "main.tlane:done"))["body"];
    let query = body["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "Sql").unwrap();
    assert_eq!(scalars(query), [&scalar(0, row(&graph, "data.tlane:low"))]);
}

/// The `binding` of each operation called `name`.
fn bindings(graph: &Value, name: &str) -> Vec<Value> {
    let nodes = graph["nodes"].as_array().unwrap().iter();
    nodes.filter(|n| n["name"] == name).map(|n| n["binding"].clone()).collect()
}

const HEAD: &str = "import \"types.tlane\"\nfrom \"ops/leaf.py\" import pair, twice, total\nlet a = [{ x: 1 }, { x: 2 }]\nlet b = [{ x: 3 }, { x: 4 }]\n";

#[test]
fn operations_in_a_fn_have_the_names_of_its_bindings() {
    let graph = graph(&format!(
        "{HEAD}fn stage(rows) {{
  let moving = pair(rows.x)
  let selected = sql`SELECT moving.low AS x FROM ${{moving}} moving`
  let res = selected extend {{ audio = twice(res.x) }}
  return total(res.audio group all)
}}
let first = stage(a)
let second = stage(b)
let named = twice(a.x)
"
    ));
    // Both calls agree on each name.
    assert_eq!(bindings(&graph, "pair"), ["moving", "moving"]);
    assert_eq!(bindings(&graph, "SQL"), ["selected", "selected"]);
    let mut twice = bindings(&graph, "twice");
    twice.sort_by_key(Value::to_string);
    assert_eq!(twice, [json!("audio"), json!("audio"), Value::Null]);
    // A table of the module names its operation itself.
    for node in graph["nodes"].as_array().unwrap() {
        assert!(node["tables"] == json!([]) || node.get("binding").is_none(), "{node}");
    }
}

#[test]
fn an_operation_that_fns_name_differently_has_no_binding() {
    let graph = graph(&format!(
        "{HEAD}fn one(rows) {{
  let early = pair(rows.x)
  return total(early.low group all)
}}
fn two(rows) {{
  let late = pair(rows.x)
  return total(late.high group all)
}}
let left = one(a)
let right = two(a)
let apart = two(b)
"
    ));
    let mut found = bindings(&graph, "pair");
    found.sort_by_key(Value::to_string);
    assert_eq!(found, [json!("late"), Value::Null]);
}

#[test]
fn an_operation_that_is_a_let_and_a_column_of_other_names_has_no_binding() {
    let graph = graph(&format!(
        "{HEAD}fn one(rows) {{
  let early = twice(rows.x)
  return total(early.value group all)
}}
fn two(rows) {{
  let wide = rows extend {{ late = twice(rows.x) }}
  return pair(wide.late)
}}
let left = one(a)
let right = two(a)
let apart = two(b)
"
    ));
    let mut found = bindings(&graph, "twice");
    found.sort_by_key(Value::to_string);
    assert_eq!(found, [json!("late"), Value::Null]);
}

/// A loop body has the operation that the fn calls `inner`, under another name.
const SHARED: &str = "fn stage(rows) {
  let inner = twice(rows.x)
  return total(inner.value group all)
}
let result = stage(a)
let out = loop(max_iters = 2) {
  let other = twice(a.x)
  return other
}
";

#[test]
fn a_loop_body_neither_takes_nor_gives_the_name_of_a_fn_binding() {
    let graph = graph(&format!("{HEAD}{SHARED}"));
    assert_eq!(bindings(&graph, "twice"), ["inner"]);
    let body = &node(&graph["nodes"], row(&graph, "main.tlane:out"))["body"];
    let inner = node(&body["nodes"], row(body, "main.tlane:out.other"));
    assert!(graph["nodes"].as_array().unwrap().iter().any(|n| n["id"] == inner["id"]));
    assert!(inner.get("binding").is_none());
}

#[test]
fn an_archived_compilation_keeps_the_names_of_fn_bindings() {
    let source = format!("{HEAD}{SHARED}");
    let fs = project(&[("main.tlane", &source)]);
    let mut frontend = frontend();
    let mut editor = tl_lsp::Editor::archived(frontend.compile(&fs).unwrap());
    let graph = editor.request(&mut frontend, &fs, "main.tlane", "tensorlane/graph", &at(0, 0)).unwrap();
    assert_eq!(bindings(&graph, "twice"), ["inner"]);
}
