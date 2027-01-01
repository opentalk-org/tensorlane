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
    // Manifests open read-only; data, other listed files and unlisted paths do not.
    let mut source =
        |path: &str| editor.request(&mut compiler, &fs, "", "tensorlane/source", &json!({"path": path}));
    assert_eq!(source("tl.lock").unwrap(), "# pins\n");
    assert!(source("README.md").is_err(), "nobody knows what other files hold");
    assert!(source("data/rows.jsonl").is_err(), "data opens in the Data viewer");
    assert!(source("missing.py").is_err());
}

/// A page and the Explorer still open while the code does not compile, whichever way the file is named.
#[test]
fn sources_are_listed_and_read_without_a_compilation() {
    let mut fs = repo("let broken = \n");
    fs.add("views/page.html", "<p>");
    let read = |path: &str, params: serde_json::Value| {
        let mut compiler = Frontend::new(|_: &str, _: &_| panic!("compiled"));
        Editor::default().request(&mut compiler, &fs, path, "tensorlane/source", &params)
    };
    assert_eq!(read("views/page.html", json!({})).unwrap(), "<p>");
    assert_eq!(read("", json!({"path": "views/page.html"})).unwrap(), "<p>");
    assert_eq!(read("main.tlane", json!({"path": "views/page.html"})).unwrap(), "<p>");
    assert_eq!(read("main.tlane", json!({})).unwrap(), "let broken = \n");
    assert!(read("main.tlane", json!({"path": "../views/page.html"})).is_err());
    for method in ["tensorlane/files", "tensorlane/source"] {
        assert!(tl_lsp::plain(method), "{method}");
    }
    assert!(!tl_lsp::plain("tensorlane/graph"));
}

/// What a file is called decides whether it is read, whether the project compiles or not.
#[test]
fn only_code_views_and_manifests_are_read() {
    let compiles = "let rows = jsonl(\"data.jsonl\")\n";
    for (code, main) in [("whole", compiles), ("broken", "let rows = jsonl(\"data.jsonl\")\nlet broken = \n")]
    {
        let mut fs = repo(main);
        let read = ["lib/a.pyi", "src/lib.rs", "views/page.html", "tl.toml", "tl.lock", "pyproject.toml"];
        let locks = ["uv.lock", "Cargo.toml", "Cargo.lock", "@audio/Cargo.toml", "@audio/@dsp/tl.lock"];
        let system = ["pixi.toml", "pixi.lock", "@audio/pixi.lock"];
        let refused = [".env", "secrets.toml", "tl.local.toml", "other.lock", "credentials.json", "id_rsa"];
        let nested = ["private/Cargo.toml", "private/tl.toml", "@audio/private/uv.lock", "private/pixi.toml"];
        let data =
            ["key.pem", "data.csv", "data.jsonl", "README.md", "views/a/b.html", "page.html", "my-tl.toml"];
        for path in read.iter().chain(&locks).chain(&system).chain(&refused).chain(&nested).chain(&data) {
            fs.add(path, "{\"x\": 1}\n");
        }
        let mut compiler = Frontend::new(fixtures::no_sql);
        // An editor that compiled the project before answers the same.
        for compile in [false, true] {
            let mut editor = Editor::default();
            let mut ask = |method: &str, path: &str| {
                editor.request(&mut compiler, &fs, "", method, &json!({"path": path}))
            };
            if compile {
                ask("tensorlane/fileRoles", "").unwrap();
            }
            for path in read.iter().chain(&locks).chain(&system) {
                assert!(path.starts_with("views/") || tl_lsp::is_compiled(path), "{path}");
                assert_eq!(ask("tensorlane/source", path).unwrap(), "{\"x\": 1}\n", "{code} {path}");
            }
            for path in refused.iter().chain(&nested).chain(&data) {
                let error = ask("tensorlane/source", path).unwrap_err().to_string();
                assert!(error.contains("expected a source"), "{code} {path}: {error}");
            }
        }
    }
}

/// Data may be called like code or a lock, and what the project compiled to says that it is data.
#[test]
fn data_with_the_name_of_code_is_refused_once_compiled() {
    let data = ["rows.py", "Cargo.lock", "private/Cargo.toml"];
    let inputs = data.iter().enumerate().map(|(i, path)| format!("let rows{i}: Row = jsonl(\"{path}\")\n"));
    let mut fs = repo(&format!("{SOURCE}type Row {{ x: int }}\n{}", inputs.collect::<String>()));
    for (path, text) in tl_lang::generate(&fs).unwrap() {
        fs.add(&path, text);
    }
    data.iter().for_each(|path| fs.add(path, ""));
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut ask =
        |method: &str, path: &str| editor.request(&mut compiler, &fs, "", method, &json!({"path": path}));
    let roles = ask("tensorlane/fileRoles", "").unwrap();
    assert_eq!(roles["compiled"], true, "{roles}");
    for path in data {
        let file = roles["files"].as_array().unwrap().iter().find(|file| file["path"] == path).unwrap();
        assert_eq!(file["role"], "data", "{file}");
        let error = ask("tensorlane/source", path).unwrap_err().to_string();
        assert!(error.contains("expected a source"), "{path}: {error}");
    }
    assert!(ask("tensorlane/source", "ops.py").is_ok());
}

/// Without a compilation, every file that an input could read is data: by the strings of the pipelines and by the lock.
#[test]
fn data_with_the_name_of_code_is_refused_in_broken_code() {
    let root = format!("[roots]\n\"rows.py\" = {{ id = \"{0}\", schema = \"{0}\" }}\n", "0".repeat(64));
    for (code, lock) in [
        ("let rows = jsonl(\"rows.py\")\nlet broken = \n", ""),
        ("let rows = jsonl(\"rows.py\")\nlet broken = absent(1)\n", ""),
        ("let rows = jsonl(\"ro\" + \"ws.py\")\nlet broken = \n", ""),
        ("let rows = jsonl(\"rows\\u002epy\")\nlet broken = \n", ""),
        ("let broken = \"\nlet rows = jsonl(\"rows.py\")\n", ""),
        ("let broken = \"\nlet rows = jsonl(\"rows\\u002epy\")\n", ""),
        ("let broken = ;\nlet rows = jsonl(\"rows\\u002epy\")\n", ""),
        ("let broken = \"a\\\"\nlet rows = jsonl(\"r\\u006fws\\u002epy\")\n", ""),
        ("let broken = \n", "[roots\n\"rows\\u002epy\" = 1\n"),
        ("let broken = \n", root.as_str()),
        ("let broken = \n", "[roots\n\"rows.py\" = 1\n"),
    ] {
        let mut fs = repo(&format!("from \"ops.py\" import f\n{code}"));
        for (path, text) in [("rows.py", "secret"), ("ops.py", "x = 1\n"), ("tl.lock", lock)] {
            fs.add(path, text);
        }
        let mut compiler = Frontend::new(fixtures::no_sql);
        let mut editor = Editor::default();
        let mut ask =
            |method: &str, path: &str| editor.request(&mut compiler, &fs, "", method, &json!({"path": path}));
        assert_eq!(ask("tensorlane/fileRoles", "").unwrap()["compiled"], false, "{code}");
        assert!(ask("tensorlane/source", "rows.py").is_err(), "{code} {lock}");
        for shown in ["ops.py", "main.tlane", "tl.lock"] {
            assert!(ask("tensorlane/source", shown).is_ok(), "{code} {lock} {shown}");
        }
    }
}

/// A name may hold what else would end it, also where the code cannot be read.
#[test]
fn a_quoted_name_is_read_whole_after_an_error() {
    let mut fs = repo("let broken = ;\nlet rows = jsonl(\"a\\\"b, (c)=\\u0064.py\")\n");
    fs.add("a\"b, (c)=d.py", "secret");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let mut ask =
        |method: &str, path: &str| editor.request(&mut compiler, &fs, "", method, &json!({"path": path}));
    assert_eq!(ask("tensorlane/fileRoles", "").unwrap()["compiled"], false);
    assert!(ask("tensorlane/source", "a\"b, (c)=d.py").is_err());
}
