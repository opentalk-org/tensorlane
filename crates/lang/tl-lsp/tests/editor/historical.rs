use super::{Editor, Frontend, InMemoryVfs, Value, at, fixtures, json, repo};
#[test]
fn historical_aliases_keep_separate_editor_targets_and_rename_sites() {
    let spread = "let both = [...first, ...second]";
    let mut fs = InMemoryVfs::default();
    fs.add(
        "main.tlane",
        format!(
            "external rows: {{id:int}}
let alpha = rows
let beta = rows
let first = alpha@main
let second = beta@main
{spread}"
        ),
    );
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut request =
        |method, params: Value| editor.request(&mut compiler, &fs, "main.tlane", method, &params).unwrap();
    let graph = request("tensorlane/graph", at(0, 0));
    let nodes = graph["nodes"].as_array().unwrap();
    let union = nodes.iter().find(|node| node["kind"] == "Union").unwrap();
    let inputs = union["inputs"].as_array().unwrap();
    let current = request("tensorlane/target", at(1, 5));
    assert!(current["id"].is_string());
    assert_eq!(current["id"], request("tensorlane/target", at(2, 5))["id"]);
    for (name, line, slot) in [("first", 3, "0"), ("second", 4, "1")] {
        let target = request("tensorlane/target", at(5, spread.find(name).unwrap() + 1));
        assert_eq!(target["key"], format!("main.tlane:{name}"));
        assert_ne!(target["id"], current["id"]);
        let owner = nodes.iter().find(|node| node["id"] == target["id"]).unwrap();
        assert_eq!(owner["tables"], json!([target["key"]]));
        assert_eq!(owner["range"]["start"], at(line, 4)["position"]);
        let edge = inputs.iter().find(|edge| edge["slot"] == slot).unwrap();
        assert_eq!(edge["id"], target["id"]);
    }

    let mut params = at(3, 5);
    params["newName"] = json!("archived");
    let edit = request("textDocument/rename", params);
    let changes = edit["changes"]["file:///workspace/main.tlane"].as_array().unwrap();
    assert_eq!(changes.len(), 2);
    for (change, start) in changes.iter().zip([at(3, 4), at(5, spread.find("first").unwrap())]) {
        assert_eq!(change["range"]["start"], start["position"]);
        assert_eq!(change["newText"], "archived");
    }
}

#[test]
fn rename_keeps_a_revision_with_the_same_spelling_as_a_table() {
    let source = "let main = [1]\nlet prior = data@main\nlet again = data@ /*ref*/ main\nlet data = main";
    let fs = repo(source);
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut request =
        |method, params: Value| editor.request(&mut compiler, &fs, "main.tlane", method, &params).unwrap();
    let mut params = at(0, 5);
    params["newName"] = json!("renamed");
    let edit = request("textDocument/rename", params);
    let changes = edit["changes"]["file:///workspace/main.tlane"].as_array().unwrap();
    assert_eq!(changes.len(), 2);
    for (change, line) in changes.iter().zip([0, 3]) {
        let start = source.lines().nth(line).unwrap().find("main").unwrap();
        assert_eq!(change["range"]["start"], at(line, start)["position"]);
    }
    for method in ["tensorlane/target", "textDocument/prepareRename", "textDocument/references"] {
        assert_eq!(request(method, at(1, 18)), Value::Null, "{method}");
    }
}

#[test]
fn rename_cannot_redirect_an_archived_lookup_to_another_table() {
    let fs = repo(
        r#"let same = [1]
let a = same
let prior = a@"release/1""#,
    );
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut params = at(1, 4);
    params["newName"] = json!("b");
    let result = editor.request(&mut compiler, &fs, "main.tlane", "textDocument/rename", &params);
    assert!(result.unwrap_err().to_string().contains("rename changes the computation"));
    let prepare = editor.request(&mut compiler, &fs, "main.tlane", "textDocument/prepareRename", &params);
    assert_eq!(prepare.unwrap(), Value::Null);
}

#[test]
fn archived_projection_never_previews_rows_from_the_current_table() {
    let source = "let data = [{id:1}]\nlet prior = data@main pick { id }\nlet now = data pick { id }";
    let fs = repo(source);
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut request =
        |method, params: Value| editor.request(&mut compiler, &fs, "main.tlane", method, &params).unwrap();
    let archived = source.lines().nth(1).unwrap();
    for word in ["data", "id"] {
        let pos = at(1, archived.find(word).unwrap() + 1);
        assert!(request("textDocument/definition", pos.clone()).is_object());
        assert_eq!(request("tensorlane/target", pos), Value::Null);
    }
    let field = at(2, source.lines().nth(2).unwrap().find("id").unwrap() + 1);
    assert_eq!(request("tensorlane/target", field)["key"], "main.tlane:data");
}

/// The Workbench asks one archived editor for every file, the Python source
/// and each operation's Keep selector; nothing is projected a second way.
#[test]
fn archived_editor_lists_reads_and_projects_the_committed_sources() {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", "from \"ops.py\" import twice\nlet samples = [1,2]\nlet doubled = samples extend { y = twice(samples.value) }\n");
    fs.add("ops.py", "def twice(x: int) -> int: return 2*x\n");
    fs.add("other.tlane", "let unrelated = [3]\n");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut compiled = compiler.compile(&fs).unwrap();
    // A restored compilation can differ from a fresh compile (rekeyed
    // producers). The editor must answer from it and never recompile.
    let restored = "restored".to_owned();
    compiled.graph.nodes.values_mut().for_each(|n| n.op_hash = restored.clone());
    let mut editor = Editor::archived(compiled);
    let mut request = |path, method, params: Value| editor.request(&mut compiler, &fs, path, method, &params);
    let files = request("main.tlane", "tensorlane/files", json!({})).unwrap();
    assert_eq!(files, json!(["main.tlane", "ops.py", "other.tlane"]));
    let source = request("main.tlane", "tensorlane/source", json!({"path":"ops.py"})).unwrap();
    assert_eq!(source, "def twice(x: int) -> int: return 2*x\n");
    assert!(request("main.tlane", "tensorlane/source", json!({"path":"tl.lock"})).is_err());
    let graph = request("main.tlane", "tensorlane/graph", at(0, 0)).unwrap();
    let twice = graph["nodes"].as_array().unwrap().iter().find(|n| n["name"] == "twice").expect("twice");
    assert_eq!(twice["keep"], "ops.py:twice", "{twice}");
    // The graph never carries source bytes, only their place.
    assert_eq!(twice["source"], json!({"file":"ops.py","line":1,"end":1}));
    for path in ["main.tlane", "other.tlane", "main.tlane"] {
        let graph = request(path, "tensorlane/graph", at(0, 0)).unwrap();
        let hashes = graph["nodes"].as_array().unwrap().iter().map(|n| &n["op_hash"]).collect::<Vec<_>>();
        assert!(!hashes.is_empty() && hashes.iter().all(|h| **h == "restored"), "{path} recompiled: {graph}");
    }
}
