mod args;
mod check;
mod contracts;
mod deps;
mod expansion;
#[path = "../../../tl-lang/tests/fixtures/mod.rs"]
mod fixtures;
mod historical;
mod loop_bodies;
mod loops;
mod lsp;
mod mounted;
mod projection;
mod provenance;
mod recovery;
mod scopes;
mod shared;
mod spreads;
mod statements;
mod unpack;
mod whole;
use serde_json::{Value, json};
use tl_lang::Frontend;
use tl_lsp::Editor;
use tl_source::InMemoryVfs;

const SOURCE: &str = r#"from "ops.py" import reconcile
type Order { key id: str, user_id: str, amount: float }
external orders: Order
external payments: { uid: str, amount: float }
let balances = reconcile(
  orders.amount,
  payments.amount cogroup by orders.user_id == payments.uid,
)
// balances
let demo = "balances"
let private = ["do not serialize this"]
"#;

fn repo(source: &str) -> InMemoryVfs {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", source);
    fs.add("ops.py", "from collections.abc import Iterator\ndef reconcile(orders: list[float], payments: Iterator[float]) -> float:\n    return sum(orders) - sum(payments)\n");
    fs
}

fn at(line: usize, col: usize) -> Value {
    json!({"textDocument":{"uri":"file:///workspace/main.tlane"},"position":{"line":line,"character":col}})
}

#[test]
fn graph_blocker_matches_the_cross_file_diagnostic_and_clears_after_repair() {
    let mut fs = repo("let data = [1]\n");
    fs.add("inputs.tlane", "let valid = [1]\nlet incomplete = ");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut args = at(0, 0);
    args["includeDiagnostics"] = json!(true);
    let mut request = |method| editor.request(&mut compiler, &fs, "main.tlane", method, &args).unwrap();
    let graph = request("tensorlane/graph");
    let report = request("textDocument/diagnostic");
    let issue = &graph["diagnostic"];
    let expected = &report["relatedDocuments"]["file:///workspace/inputs.tlane"]["items"][0];
    assert_eq!(issue["file"], "inputs.tlane", "{graph}");
    assert_eq!(issue["range"], expected["range"]);
    assert_eq!(issue["message"], expected["message"]);
    assert!(!issue["message"].as_str().unwrap().contains("inputs.tlane:"));
    assert_eq!(graph["errorCount"], 1);
    assert!(graph.get("nodes").is_none());
    fs.add("inputs.tlane", "let valid = [1]\n");
    let graph =
        Editor::default().request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &args).unwrap();
    assert!(graph["nodes"].is_array() && graph.get("diagnostic").is_none(), "{graph}");
}

#[test]
fn graph_and_hover_share_language_types_for_nested_nullable_fields() {
    let fs = repo("external items: { score: float?, count: int, labels: list[str]? }\n");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut request = |method| editor.request(&mut compiler, &fs, "main.tlane", method, &at(0, 10)).unwrap();
    let graph = request("tensorlane/graph");
    let hover = request("textDocument/hover");
    for (i, label) in ["float?", "int", "list[str]?"].iter().enumerate() {
        assert_eq!(graph["tables"][0]["schema"][i]["displayType"], *label);
        assert_eq!(graph["nodes"][0]["ports"][""][i]["displayType"], *label);
        assert!(hover["contents"]["value"].as_str().unwrap().contains(label));
    }
    assert_eq!(graph["tables"][0]["schema"][0]["ty"], json!({"Nullable":"Float"}));
}

#[test]
fn a_shared_row_producer_is_located_at_its_base_table() {
    // `a_scores` extends `zbase` and sorts before it: the producer of their
    // shared rows must still point at `zbase`, where it is written.
    let mut fs = InMemoryVfs::default();
    fs.add(
        "main.tlane",
        "from \"ops.py\" import twice\nlet zbase = [1, 2]\nlet a_scores = zbase extend { doubled = twice(zbase.value) }\n",
    );
    fs.add("ops.py", "def twice(x: int) -> int: return 2*x\n");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let graph = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap();
    let tables = graph["tables"].as_array().unwrap();
    let base = tables.iter().find(|t| t["name"] == "main.tlane:zbase").unwrap();
    let node = graph["nodes"].as_array().unwrap().iter().find(|n| n["id"] == base["row"]["node"]).unwrap();
    assert_eq!(node["range"], base["range"], "{graph}");
    assert_eq!(node["range"]["start"]["line"], 1);
}

#[test]
fn graph_preserves_the_field_bound_to_each_scalar_port() {
    let mut fs = InMemoryVfs::default();
    fs.add(
        "main.tlane",
        r#"from "ops.py" import counts, twice
let samples = [1,2]
let scores = samples extend {
    (ipa_edits, ipa_chars) = counts(samples.value)
}
fn measure(rows) {
    let hidden = rows extend { audio = twice(rows.value) }
    let result = twice(hidden.audio)
    return result
}
let final_scores = measure(samples)
"#,
    );
    fs.add(
        "ops.py",
        "def counts(x: int) -> tuple[int, int]: return (x, x)\ndef twice(x: int) -> int: return 2*x\n",
    );
    let mut compiler = Frontend::new(fixtures::no_sql);
    let graph = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap();
    let nodes = graph["nodes"].as_array().unwrap();
    let ports = &nodes.iter().find(|n| n["name"] == "counts").unwrap()["ports"];
    assert_eq!(ports["0"][0]["binding"], "ipa_edits");
    assert_eq!(ports["1"][0]["binding"], "ipa_chars");
    assert_eq!(ports["1"][0]["name"], "value");
    assert!(nodes.iter().any(|n| n["ports"][""][0]["binding"] == "audio"));
    assert!(!graph["tables"].as_array().unwrap().iter().any(|t| t["name"] == "main.tlane:hidden"));
}

#[test]
fn compiler_information_is_shared_between_navigation_and_graph() {
    let mut fs = repo(SOURCE);
    for (name, data) in tl_lang::generate(&fs).unwrap() {
        fs.add(&name, data);
    }
    let mut editor = Editor::default();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut request =
        |method, line, col| editor.request(&mut compiler, &fs, "main.tlane", method, &at(line, col)).unwrap();
    let report = request("textDocument/diagnostic", 0, 0);
    assert_eq!(report["items"], json!([]), "{report}");
    let hover = request("textDocument/hover", 4, 5);
    let label = hover["contents"]["value"].as_str().unwrap();
    assert!(label.contains("interface balances {") && label.contains("per key"), "{label}");
    assert!(label.contains("user_id: str;") && label.contains("value: float;"), "{label}");
    assert_eq!(label.matches("value: float").count(), 1);
    let order = request("textDocument/hover", 1, 6);
    let schema = order["contents"]["value"].as_str().unwrap();
    assert!(schema.contains("interface Order") && schema.contains("// key"), "{schema}");
    let python = request("textDocument/hover", 4, 16);
    assert!(python["contents"]["value"].as_str().unwrap().contains("```python\ndef reconcile("));
    let py = request("textDocument/definition", 4, 16);
    assert_eq!(py["uri"], "file:///workspace/ops.py");
    assert_eq!(py["range"]["start"], at(1, 4)["position"]);
    assert_eq!(request("textDocument/definition", 5, 11)["range"]["start"]["line"], 1);
    let help = request("textDocument/signatureHelp", 6, 10);
    assert_eq!(help["activeParameter"], 1);
    assert!(help["signatures"][0]["label"].as_str().unwrap().contains("payments: Iterator[float]"));
    let outline = request("textDocument/documentSymbol", 0, 0);
    assert!(outline.as_array().unwrap().iter().any(|s| s["name"] == "balances"));
    let order = outline.as_array().unwrap().iter().find(|s| s["name"] == "Order").expect("type symbol");
    assert_eq!(order["kind"], 23, "a record type is an LSP Struct");
    let target = request("tensorlane/target", 4, 5);
    assert_eq!(target["key"], "main.tlane:balances");
    assert_eq!(request("tensorlane/target", 5, 11)["column"], "amount");
    let graph = request("tensorlane/graph", 0, 0);
    assert_eq!(graph["version"], 1);
    assert!(!graph.to_string().contains("do not serialize this"));
    let node = graph["nodes"].as_array().unwrap().iter().find(|n| n["id"] == target["id"]).unwrap();
    assert_eq!(target["ops"][target["id"].as_str().unwrap()], node["op_hash"]);
    assert_eq!(node["shape"], "Reduce");
    assert_eq!(node["inputs"].as_array().unwrap().iter().filter(|i| i["column"] == "amount").count(), 2);
    for (line, col) in [(8, 4), (9, 14)] {
        assert!(request("tensorlane/target", line, col).is_null());
        assert!(request("textDocument/hover", line, col).is_null());
    }
}

#[test]
fn unfinished_statements_and_errors_keep_local_editing_but_disable_live_targets() {
    let mut compiler = Frontend::new(fixtures::no_sql);
    let src = SOURCE.split_once("orders.amount").unwrap().0.to_string() + "orders.";
    let fs = repo(&src);
    let completions = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "textDocument/completion", &at(5, 9))
        .unwrap();
    assert!(completions.as_array().unwrap().iter().any(|c| c["label"] == "amount"), "{completions}");
    let fs = repo(&SOURCE.replace("==", "="));
    let mut editor = Editor::default();
    let mut request =
        |method, params: Value| editor.request(&mut compiler, &fs, "main.tlane", method, &params).unwrap();
    assert!(request("tensorlane/target", at(4, 5)).is_null());
    let report = request("textDocument/diagnostic", at(0, 0));
    let mut params = at(6, 44);
    params["context"] = json!({"diagnostics":report["items"]});
    let fixes = request("textDocument/codeAction", params);
    let edit = &fixes[0]["edit"]["changes"]["file:///workspace/main.tlane"][0];
    assert_eq!(edit["newText"], "==", "{report}");
    assert_eq!(edit["range"]["start"], at(6, 44)["position"]);
}

#[test]
fn rename_preserves_aliases_and_excludes_text() {
    let mut fs = InMemoryVfs::default();
    fs.add("a.tlane", "let data = [1]\nlet taken = [2]");
    fs.add(
        "main.tlane",
        "import \"a.tlane\" as src\nlet out = src.data // src.data\nlet info = \"src.data\"",
    );
    let mut editor = Editor::default();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut params = at(1, 15);
    params["context"] = json!({"includeDeclaration":true});
    let mut request =
        |method, params: &Value| editor.request(&mut compiler, &fs, "main.tlane", method, params);
    let refs = request("textDocument/references", &params).unwrap();
    assert_eq!(refs.as_array().unwrap().len(), 2, "{refs}");
    params["newName"] = json!("fresh");
    let edits = request("textDocument/rename", &params).unwrap();
    assert_eq!(edits["changes"]["file:///workspace/a.tlane"][0]["newText"], "fresh");
    let changes = &edits["changes"]["file:///workspace/main.tlane"];
    assert_eq!(changes.as_array().unwrap().len(), 1);
    assert_eq!(changes[0]["range"]["start"], at(1, 14)["position"]);
    params["newName"] = json!("taken");
    assert!(request("textDocument/rename", &params).is_err());
}

#[test]
fn rust_and_computed_column_navigation_uses_the_column_producer() {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", "from \"entry.rs\" import twice\nlet nums=[1]\nlet out=nums extend { val=twice(nums.value) }\nlet seen = twice(out.val)");
    fs.add("entry.rs", "// twice\npub fn twice(arg:i64)->i64 { arg * 2 }");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut req = |method, pos| editor.request(&mut compiler, &fs, "main.tlane", method, &pos).unwrap();
    let def = req("textDocument/definition", at(3, 14));
    assert_eq!(def["uri"], "file:///workspace/entry.rs");
    assert_eq!(def["range"]["start"], at(1, 7)["position"]);
    let target = req("tensorlane/target", at(3, 22));
    assert_eq!(target["column"], "val", "{target}");
    assert_eq!(target["ops"].as_object().unwrap().len(), 2);
    assert_ne!(target["id"], target["producer"]);
    assert!(target["ops"].get(target["producer"].as_str().unwrap()).is_some());
    let hover = req("textDocument/hover", at(3, 22));
    let detail = hover["contents"]["value"].as_str().unwrap();
    assert!(detail.contains("`twice`") && detail.contains("**Invocation**　1 → 1"), "{detail}");
}

#[test]
fn a_field_or_a_shadowing_parameter_is_not_a_reference_to_the_table() {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", "let data=[1]\nexternal vals: { data: int }\nfn identity(data) { return data }\nlet copy=identity(data)");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let report = compiler.check(&fs).unwrap();
    assert!(report.compilation.is_some(), "{:?}", report.diagnostics);
    let mut params = at(0, 5);
    params["newName"] = json!("fresh");
    let edits = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "textDocument/rename", &params)
        .unwrap();
    let edits = edits["changes"]["file:///workspace/main.tlane"].as_array().unwrap();
    assert_eq!(edits.len(), 2, "{edits:?}");
    assert_eq!(edits[1]["range"]["start"]["line"], 3);
}
