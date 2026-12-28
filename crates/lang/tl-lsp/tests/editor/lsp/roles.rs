//! `tensorlane/fileRoles` classifies by what the compilation read or hashed.
use crate::{SOURCE, fixtures, repo};
use serde_json::json;
use tl_lang::Frontend;
use tl_lsp::Editor;

#[test]
fn roles_follow_the_compilation_not_extensions() {
    let mut fs = repo(SOURCE);
    let generated = tl_lang::generate(&fs).unwrap();
    for (path, text) in &generated {
        fs.add(path, text.as_str());
    }
    fs.add("tl.lock", "# pins\n");
    fs.add("README.md", "# docs\n");
    fs.add("scripts/plot.py", "print('not an operation')\n");
    fs.add("data/rows.jsonl", "{\"x\": 1}\n");
    fs.add("inputs.tlane", "let rows = jsonl(\"data/rows.jsonl\")\n");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let answer = editor
        .request(&mut compiler, &fs, "", "tensorlane/fileRoles", &json!({}))
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(answer["compiled"], true, "{answer}");
    let files = answer["files"].as_array().unwrap();
    let role = |path: &str| {
        let file = files.iter().find(|f| f["path"] == path).unwrap_or_else(|| panic!("{path}: {answer}"));
        file["role"].as_str().unwrap().to_owned()
    };
    assert_eq!(role("main.tlane"), "source");
    assert_eq!(role("ops.py"), "source");
    assert_eq!(role("tl.lock"), "lock");
    assert_eq!(role("README.md"), "other");
    assert_eq!(role("scripts/plot.py"), "other", "a Python file no operation reaches");
    assert_eq!(role("data/rows.jsonl"), "data");
    let types: Vec<_> = generated.keys().collect();
    assert!(!types.is_empty(), "the record type generates Python types");
    for path in types {
        assert_eq!(role(path), "generated");
    }
    let data = files.iter().find(|f| f["path"] == "data/rows.jsonl").unwrap();
    assert_eq!(data["bytes"], 9);
    assert_eq!(data["ops"].as_array().map(Vec::len), Some(1), "the input reading it: {data}");
    // The operation names the code its hash reaches.
    let ops = files.iter().find(|f| f["path"] == "ops.py").unwrap();
    assert_eq!(ops["ops"].as_array().map(Vec::len), Some(1), "{ops}");
    // Listed text files open read-only; data files and unlisted paths do not.
    let mut source =
        |path: &str| editor.request(&mut compiler, &fs, "", "tensorlane/source", &json!({"path": path}));
    assert_eq!(source("tl.lock").unwrap(), "# pins\n");
    assert_eq!(source("README.md").unwrap(), "# docs\n");
    assert!(source("data/rows.jsonl").is_err(), "data opens in the Data viewer");
    assert!(source("missing.md").is_err());
}
