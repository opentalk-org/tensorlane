use super::*;
use std::cell::Cell;
use tl_core::Map;
use tl_graph::Schema;

fn labels(items: &Value) -> Vec<&str> {
    items.as_array().unwrap().iter().map(|item| item["label"].as_str().unwrap()).collect()
}

#[test]
fn editor_only_hints_reuse_the_checked_bindings_once_per_revision() {
    for line in ["let partial = raw.", "let partial = missing(x)"] {
        let fs = repo(&format!(
            "external raw: {{ id: int }}\nlet view = sql`select id from ${{raw}}`\n{line}\nlet next = view.unknown\n"
        ));
        let checks = Cell::new(0);
        let mut compiler = Frontend::new(|_: &str, inputs: &Map<String, Schema>| {
            checks.set(checks.get() + 1);
            Ok(inputs.values().next().unwrap().clone())
        });
        let mut editor = Editor::default();
        let mut request =
            |method, pos| editor.request(&mut compiler, &fs, "main.tlane", method, &pos).unwrap();
        let pos = || at(3, "let next = view.".len());
        let report = request("textDocument/diagnostic", pos());
        assert!(!report["items"].as_array().unwrap().is_empty());
        for _ in 0..3 {
            assert_eq!(labels(&request("textDocument/completion", pos())), ["id"]);
            assert!(request("textDocument/definition", at(3, 12))["uri"].is_string());
            assert!(request("tensorlane/target", at(1, 5)).is_null());
            assert!(request("textDocument/prepareRename", at(1, 5)).is_null());
            assert_eq!(request("textDocument/codeLens", pos()), json!([]));
        }
        assert_eq!(checks.get(), 1, "{line}");
        assert_eq!(request("textDocument/diagnostic", pos()), report);
    }
}

#[test]
fn malformed_bodies_never_lift_local_or_quoted_declarations() {
    let source = r#"fn broken(input) {
  let pending = foo(
  let inner = [2]
  // let commented = [3]
  let query = sql`SELECT 'let embedded = [0]'`
}
let after = ["🦀"]
let end = after
"#;
    let fs = repo(source);
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut request = |method, pos| {
        tl_lsp::Editor::default().request(&mut compiler, &fs, "main.tlane", method, &pos).unwrap()
    };
    let symbols = request("textDocument/documentSymbol", at(6, 5));
    let names =
        symbols.as_array().unwrap().iter().map(|item| item["name"].as_str().unwrap()).collect::<Vec<_>>();
    assert_eq!(names, ["after", "end"]);
    let after = request("textDocument/definition", at(7, 12));
    assert_eq!(after["range"]["start"], json!({"line": 6, "character": 4}));
}

#[test]
fn incomplete_calls_only_offer_parameters_and_options_that_fit() {
    let complete = |line: &str| {
        let source = format!("from \"ops.py\" import reconcile\nfn pass_through(t) {{ return t }}\n{line}");
        let fs = repo(&source);
        let mut compiler = Frontend::new(fixtures::no_sql);
        tl_lsp::Editor::default()
            .request(&mut compiler, &fs, "main.tlane", "textDocument/completion", &at(2, line.len()))
            .unwrap()
    };
    for (call, expected) in [
        ("reconcile(a, @", vec!["batch", "key", "order", "ranks"]),
        ("reconcile(a group by a.k, @", vec!["batch", "key", "order"]),
        ("reconcile(a group all, @", vec!["key", "order"]),
        ("reconcile(a,b cogroup by a.k == b.k, @", vec!["key", "order"]),
        ("reconcile(a, @batch<=10, @order=\"input\", @", vec!["key"]),
        ("reconcile(a, @ranks=4, @key=\"k\", @", vec!["order"]),
        ("pass_through(a, @", vec![]),
        ("jsonl(\"data.jsonl\", @", vec![]),
        ("reconcile(a@", vec![]),
        ("a@", vec![]),
    ] {
        assert_eq!(labels(&complete(&format!("let answer = {call}"))), expected, "{call}");
    }
    let suggested = complete("let answer = reconcile(nested(a, b), ");
    let suggestions = labels(&suggested);
    assert!(suggestions.contains(&"payments = "), "{suggestions:?}");
    assert!(!suggestions.contains(&"orders = "));
}

#[test]
fn unused_worker_sources_are_still_checked_before_offering_live_actions() {
    let mut fs = repo("let input = [1]\n");
    fs.add("utils.rs", r#"pub fn f() -> &'static str { include_str!("path.txt") }"#);
    fs.add("other/Cargo.toml", r#"build = "../../escape.rs""#);
    let mut compiler = Frontend::new(fixtures::no_sql);
    let check = compiler.check(&fs).unwrap();
    assert!(check.compilation.is_none());
    for name in ["utils.rs", "other/Cargo.toml"] {
        assert!(
            check.diagnostics.iter().any(|d| d.file == name && d.code == "source"),
            "{:?}",
            check.diagnostics
        );
    }
    fs.add("path.txt", "hello");
    fs.add("other/Cargo.toml", "[workspace]");
    assert!(compiler.check(&fs).unwrap().compilation.is_some());
}

#[test]
fn private_names_label_their_own_scalar_ports_without_becoming_live_tables() {
    let source = r#"from "ops.py" import up, pair, diff
let samples = [1,2,3]
fn adjust(input) {
  let rounded = up(input)
  let (minimum, maximum) = pair(rounded)
  let result = diff(minimum, maximum)
  return result
}
let delta = adjust(samples)
"#;
    let mut fs = repo(source);
    fs.add("ops.py", "def up(x: int) -> int: return x + 1\ndef pair(x: int) -> tuple[int,int]: return x, x + 1\ndef diff(x: int, y: int) -> int: return y - x\n");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let graph = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &at(0, 0))
        .unwrap();
    let port = |op: &str, port: &str| {
        let n = graph["nodes"].as_array().unwrap().iter().find(|n| n["name"] == op).unwrap();
        n["ports"][port][0]["binding"].clone()
    };
    assert_eq!(port("up", ""), "rounded");
    assert_eq!(port("pair", "0"), "minimum");
    assert_eq!(port("pair", "1"), "maximum");
    assert_eq!(port("diff", ""), Value::Null);
    assert_eq!(graph["tables"].as_array().unwrap().len(), 2);
}

#[test]
fn an_incomplete_pipeline_never_reuses_live_targets_across_revisions() {
    let mut frontend = Frontend::new(fixtures::no_sql);
    for (expression, valid) in [("rows", true), ("rows.", false), ("rows", true)] {
        let fs = repo(&format!("let rows=[1,2]\nlet output={expression}"));
        let mut editor = Editor::default();
        let mut ask = |method| editor.request(&mut frontend, &fs, "main.tlane", method, &at(0, 5)).unwrap();
        let report = ask("textDocument/diagnostic");
        assert_eq!(report["items"].as_array().unwrap().is_empty(), valid);
        assert_eq!(ask("tensorlane/target").is_null(), !valid);
        if !valid {
            assert!(ask("textDocument/prepareRename").is_null());
        }
        assert_eq!(frontend.check(&fs).unwrap().compilation.is_some(), valid);
    }
}
