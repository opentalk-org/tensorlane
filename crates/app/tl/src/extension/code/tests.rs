use tl_source::InMemoryVfs;

use super::*;

mod data;

fn batch(view: &dyn Vfs) -> Batch<'_> {
    Batch::new(view, Default::default()).unwrap()
}

fn ask(view: &InMemoryVfs, method: &str, path: &str, params: Value) -> Result<Value> {
    let params = serde_json::from_value(params).unwrap();
    batch(view).one(&EditorRequest { path: path.into(), method: method.into(), params })
}

#[test]
fn a_version_shows_its_code_and_nothing_else() {
    let mut view = InMemoryVfs::default();
    view.add(
        "a.tlane",
        "type Row { x: int }\nexternal numbers: Row\nlet rows: Row = jsonl(\"data.jsonl\")\n",
    );
    view.add("views/page.html", "<p>");
    view.add("data.jsonl", "secret");
    view.add("README.md", "# Numbers\n");
    for (path, text) in tl_lang::generate(&view).unwrap() {
        view.add(&path, text);
    }
    let get = |method, path: &str| ask(&view, method, path, json!({ "path": path }));
    assert_eq!(get("tensorlane/files", "").unwrap(), json!(["a.tlane", "ops/_types.py"]));
    assert_eq!(get("tensorlane/views", "").unwrap(), json!(["views/page.html"]));
    assert_eq!(get("tensorlane/source", "views/page.html").unwrap(), json!("<p>"));
    for refused in ["README.md", "data.jsonl", "../a.tlane", "absent.py"] {
        assert!(get("tensorlane/source", refused).is_err(), "{refused}");
    }
    let types = ask(&view, "tensorlane/types", "", json!({ "language": "typescript" })).unwrap();
    assert!(types.as_str().unwrap().contains("x: number | bigint"), "{types}");
}

#[test]
fn no_version_shows_secrets_or_data() {
    let refused = [".env", "secrets.toml", "credentials.json", "id_rsa", "key.pem", "data.csv", "data.jsonl"];
    for code in [
        "let rows: { x: int } = jsonl(\"data.jsonl\")\n",
        "let rows = jsonl(\"data.jsonl\")\nlet broken = \n",
    ] {
        let mut view = InMemoryVfs::default();
        view.add("a.tlane", code);
        view.add("tl.toml", "[app.rater]\nentry = \"app.py\"\n");
        refused.iter().for_each(|path| view.add(path, "# secret\n"));
        assert!(ask(&view, "tensorlane/source", "tl.toml", Value::Null).is_ok());
        for path in refused {
            for method in ["tensorlane/source", "textDocument/formatting"] {
                let error = ask(&view, method, path, Value::Null).unwrap_err().to_string();
                assert!(!error.contains("# secret"), "{method} {path}: {error}");
            }
        }
    }
}

#[test]
fn nobody_offers_to_rename_in_a_version() {
    let offered = ask(&InMemoryVfs::default(), "initialize", "", Value::Null).unwrap();
    let offered = offered["capabilities"].as_object().unwrap();
    assert!(offered.contains_key("hoverProvider") && !offered.contains_key("renameProvider"), "{offered:?}");
}

#[test]
fn broken_code_has_diagnostics_at_their_place() {
    let mut view = InMemoryVfs::default();
    view.add("a.tlane", "external numbers: { x: int }\nlet é = absent(numbers.x)\n");
    let found = ask(&view, "textDocument/diagnostic", "a.tlane", Value::Null).unwrap();
    let first = &found["items"][0];
    assert_eq!((&first["severity"], &first["range"]["start"]["line"]), (&json!(1), &json!(1)), "{found}");
    assert!(!first["message"].as_str().unwrap().contains("a.tlane:"), "{found}");
}

#[test]
fn a_file_is_formatted_as_one_edit() {
    let mut view = InMemoryVfs::default();
    view.add("a.tlane", "external   numbers:{x:int}\n");
    view.add("a.py", "x=1\n");
    let edits = ask(&view, "textDocument/formatting", "a.tlane", Value::Null).unwrap();
    assert_eq!(edits[0]["range"]["start"], json!({ "line": 0, "character": 0 }));
    assert_eq!(edits[0]["newText"], "external numbers: {\n  x: int\n}\n", "{edits}");
    view.add("notes.txt", "# secret\n");
    for other in ["a.py", "notes.txt"] {
        let error = ask(&view, "textDocument/formatting", other, Value::Null).unwrap_err();
        assert!(error.to_string().contains("only .tlane"), "{other}: {error}");
    }
}

#[test]
fn a_batch_sends_and_compiles_only_so_much() {
    let mut view = InMemoryVfs::default();
    view.add("large.tlane", vec![b'/'; TEXT_LIMIT as usize]);
    view.add("larger.py", vec![b'#'; TEXT_LIMIT as usize + 1]);
    let read = |path: &str| EditorRequest {
        path: path.into(),
        method: "tensorlane/source".into(),
        params: serde_json::from_value(Value::Null).unwrap(),
    };
    let mut batch = batch(&view);
    assert!(batch.one(&read("larger.py")).unwrap_err().to_string().contains("8 MiB"));
    assert!(batch.one(&read("large.tlane")).is_ok() && batch.one(&read("large.tlane")).is_ok());
    assert!(batch.one(&read("large.tlane")).unwrap_err().to_string().contains("16 MiB"));

    view.add("a.tlane", "external numbers: { x: int }\n");
    let types = json!({ "language": "python" });
    let reading = [("textDocument/diagnostic", "a.tlane", Value::Null), ("tensorlane/types", "", types)];
    let refused = |view: &InMemoryVfs, why: &str| {
        for (method, path, params) in &reading {
            let error = ask(view, method, path, params.clone()).unwrap_err().to_string();
            assert!(error.contains(why), "{method}: {error}");
        }
    };
    refused(&view, "larger.py is larger than 8 MiB");
    view.add("larger.py", vec![b'#'; TEXT_LIMIT as usize]);
    refused(&view, "too much source");
    view.0.remove("larger.py");
    assert!(ask(&view, "tensorlane/types", "", json!({ "language": "python" })).is_ok());

    view.add("tl.toml", vec![b'#'; TEXT_LIMIT as usize + 1]);
    let error = ask(&view, "tensorlane/apps", "", Value::Null).unwrap_err();
    assert!(error.to_string().contains("8 MiB"), "{error}");
    refused(&view, "tl.toml is larger than 8 MiB");
    view.0.remove("tl.toml");
    // Compiling reads the manifests of packages in any directory, and all files share one limit.
    view.add("dsp/Cargo.lock", vec![b'#'; TEXT_LIMIT as usize]);
    refused(&view, "too much source");
}

/// Counts how often somebody asks for the size of a file, which starts a process for one in Git.
struct Sized(InMemoryVfs, std::cell::Cell<usize>);

impl Vfs for Sized {
    fn paths(&self) -> Vec<String> {
        self.0.paths()
    }

    fn read(&self, path: &str) -> Result<Vec<u8>> {
        self.0.read(path)
    }

    fn size(&self, path: &str) -> Result<u64> {
        self.1.set(self.1.get() + 1);
        self.0.size(path)
    }
}

#[test]
fn a_batch_measures_the_source_once() {
    let mut view = InMemoryVfs::default();
    for file in 0..5 {
        view.add(&format!("f{file}.tlane"), format!("external n{file}: {{ x: int }}\n"));
    }
    let view = Sized(view, Default::default());
    let mut batch = batch(&view);
    let params = serde_json::from_value(json!({ "language": "python" })).unwrap();
    let request = EditorRequest { path: String::new(), method: "tensorlane/types".into(), params };
    for _ in 0..10 {
        batch.one(&request).unwrap();
    }
    assert_eq!(view.1.get(), 5);
}

#[test]
fn every_kind_of_answer_counts_toward_the_batch() {
    let mut view = InMemoryVfs::default();
    view.add("a.tlane", "let b = absent(1)\n");
    view.add("views/page.html", "<p>");
    view.add("tl.toml", "[app.rater]\nentry = \"app.py\"\n");
    view.add("app.py", "");
    let asked = |method: &str, path: &str| EditorRequest {
        path: path.into(),
        method: method.into(),
        params: serde_json::from_value(Value::Null).unwrap(),
    };
    for (method, path) in [
        ("initialize", ""),
        ("tensorlane/fileRoles", ""),
        ("tensorlane/graph", "a.tlane"),
        ("textDocument/semanticTokens/full", "a.tlane"),
        ("tensorlane/files", ""),
        ("tensorlane/views", ""),
        ("tensorlane/apps", ""),
        ("textDocument/diagnostic", "a.tlane"),
    ] {
        let mut batch = batch(&view);
        let answer = batch.answer(&asked(method, path));
        assert!(answer["result"].to_string().len() > 2, "{method}: {answer}");
        assert!(BATCH - batch.left >= answer["result"].to_string().len() as u64, "{method}");
        let used = BATCH - batch.left;
        batch.left = used - 1;
        let answer = batch.answer(&asked(method, path));
        assert!(answer["error"].as_str().unwrap().contains("16 MiB"), "{method}: {answer}");
    }
    let mut batch = batch(&view);
    assert!(batch.answer(&asked("absent", ""))["error"].is_string());
    assert!(batch.left < BATCH, "an error is an answer too");
}

/// What `ui/workbench/program.js` asks to show a version, in one batch.
#[test]
fn the_workbench_loads_a_program() {
    let mut view = InMemoryVfs::default();
    view.add("ops.py", "def twice(x: int) -> int:\n    return 2 * x\n");
    view.add(
        "a.tlane",
        "from \"ops.py\" import twice\nlet numbers = [1]\nlet doubled = twice(numbers.value)\n",
    );
    let mut batch = batch(&view);
    let mut ask = |method: &str, path: &str, params: Value| {
        let params = serde_json::from_value(params).unwrap();
        let asked = EditorRequest { path: path.into(), method: method.into(), params };
        let answer = batch.answer(&asked);
        answer.get("result").cloned().unwrap_or_else(|| panic!("{method}: {answer}"))
    };
    let legend = &ask("initialize", "", json!({}))["capabilities"]["semanticTokensProvider"]["legend"];
    assert!(legend["tokenTypes"].is_array(), "{legend}");
    let graph = ask("tensorlane/graph", "a.tlane", json!({}));
    let nodes = graph["nodes"].as_array().unwrap();
    let twice = nodes.iter().find(|node| node["name"] == "twice").unwrap();
    let operation = ask("tensorlane/operation", "a.tlane", json!({ "node": twice["id"] }));
    assert_eq!(
        (&operation["definition"]["file"], &operation["definition"]["line"]),
        (&json!("ops.py"), &json!(1))
    );
    let roles = ask("tensorlane/fileRoles", "", json!({}));
    assert_eq!((&roles["compiled"], &roles["files"][1]["role"]), (&json!(true), &json!("source")), "{roles}");
    assert!(
        !ask("textDocument/semanticTokens/full", "a.tlane", json!({}))["data"].as_array().unwrap().is_empty()
    );
    let symbols = ask("textDocument/documentSymbol", "a.tlane", json!({}));
    assert!(symbols.as_array().unwrap().iter().any(|symbol| symbol["name"] == "doubled"), "{symbols}");
    let place = json!({ "textDocument": { "uri": "file:///workspace/a.tlane" }, "position": { "line": 2, "character": 15 } });
    let definition = ask("textDocument/definition", "a.tlane", place);
    assert!(definition.to_string().contains("file:///workspace/ops.py"), "{definition}");
}

#[test]
fn a_file_is_named_by_the_request_or_its_parameters() {
    let mut view = InMemoryVfs::default();
    view.add("a.tlane", "let broken = \n");
    view.add("views/page.html", "<p>");
    let read = |path: &str, params| ask(&view, "tensorlane/source", path, params);
    for (path, params) in [
        ("views/page.html", Value::Null),
        ("", json!({ "path": "views/page.html" })),
        ("a.tlane", json!({ "path": "views/page.html" })),
    ] {
        assert_eq!(read(path, params).unwrap(), "<p>");
    }
    for (path, params) in [
        ("", Value::Null),
        ("../a.tlane", Value::Null),
        ("views/page.html", json!({ "path": "/etc/passwd" })),
        ("../a.tlane", json!({ "path": "views/page.html" })),
    ] {
        assert!(read(path, params.clone()).is_err(), "{path} {params}");
    }
    assert!(ask(&view, "textDocument/rename", "a.tlane", Value::Null).is_err());
}

#[test]
fn an_answer_is_sent_as_it_would_be_read() {
    let answer = json!({ "result": [null, true, -3, i64::MAX, u64::MAX, 1.5, 2.0, "é", [], {}, { "a": { "b": [1] } }] });
    assert_eq!(sent(answer.clone()), serde_json::from_value::<Json>(answer.clone()).unwrap());
    assert_eq!(serde_json::to_value(sent(answer.clone())).unwrap(), answer);
}

#[test]
fn places_count_like_editors_do() {
    let mut view = InMemoryVfs::default();
    view.add("a.tlane", "let a = 1\n// é𝄞b");
    let edits = ask(&view, "textDocument/formatting", "a.tlane", Value::Null).unwrap();
    assert_eq!(edits[0]["range"]["end"], json!({ "line": 1, "character": 7 }));
}
