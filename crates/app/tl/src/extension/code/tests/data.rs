//! What batches never show, keep or do too often.
use super::*;

/// Data may be called like code, and no request has to compile the project before to find out.
#[test]
fn data_with_the_name_of_code_is_refused_at_once() {
    let mut view = InMemoryVfs::default();
    view.add("a.tlane", "type Row { x: int }\nlet rows: Row = jsonl(\"rows.py\")\n");
    view.add("rows.py", "secret");
    view.add("ops.py", "x = 1\n");
    for (path, text) in tl_lang::generate(&view).unwrap() {
        view.add(&path, text);
    }
    let read = |path| ask(&view, "tensorlane/source", path, Value::Null);
    let error = read("rows.py").unwrap_err().to_string();
    assert!(error.contains("expected a source"), "{error}");
    assert_eq!(read("ops.py").unwrap(), "x = 1\n");
    // Nor does an earlier batch that compiled it matter, or one that asks for something else first.
    let version = Arc::<Version>::default();
    for paths in [["a.tlane", "rows.py"], ["rows.py", "a.tlane"]] {
        let mut batch = Batch::new(&view, version.clone()).unwrap();
        for path in paths {
            let params = serde_json::from_value(Value::Null).unwrap();
            let asked = EditorRequest { path: path.into(), method: "tensorlane/source".into(), params };
            assert_eq!(batch.one(&asked).is_ok(), path == "a.tlane", "{path}");
        }
    }
}

/// Counts how often a file is read. One that is read again was not kept.
struct Read(InMemoryVfs, std::cell::RefCell<Map<String, usize>>);

impl Vfs for Read {
    fn paths(&self) -> Vec<String> {
        self.0.paths()
    }

    fn read(&self, path: &str) -> Result<Vec<u8>> {
        *self.1.borrow_mut().entry(path.to_owned()).or_default() += 1;
        self.0.read(path)
    }

    fn size(&self, path: &str) -> Result<u64> {
        self.0.size(path)
    }
}

#[test]
fn a_batch_keeps_no_file_that_it_does_not_compile() {
    let mut view = InMemoryVfs::default();
    for n in 0..REQUESTS {
        view.add(&format!("data/{n}.csv"), "#\n");
    }
    view.add("a.tlane", "let a = 1\n");
    // They are too large to compile, and answers about them are short.
    for n in 0..3 {
        view.add(&format!("text{n}.tlane"), vec![0xff; TEXT_LIMIT as usize]);
        view.add(&format!("bad{n}.tlane"), format!("let \n{}", "#".repeat(TEXT_LIMIT as usize - 5)));
    }
    let view = Read(view, Default::default());
    let mut batch = batch(&view);
    let mut fails = |method: &str, path: &str| {
        let params = serde_json::from_value(Value::Null).unwrap();
        let asked = EditorRequest { path: path.into(), method: method.into(), params };
        assert!(batch.one(&asked).is_err(), "{method} {path}");
    };
    for method in [
        "textDocument/foldingRange",
        "textDocument/codeAction",
        "textDocument/formatting",
        "textDocument/semanticTokens/full",
        "textDocument/documentSymbol",
        "textDocument/hover",
        "textDocument/diagnostic",
        "tensorlane/graph",
    ] {
        (0..REQUESTS).for_each(|n| fails(method, &format!("data/{n}.csv")));
    }
    assert!(view.1.borrow().is_empty(), "{:?}", view.1.borrow());
    for _ in 0..2 {
        for n in 0..3 {
            fails("tensorlane/source", &format!("text{n}.tlane"));
            fails("textDocument/formatting", &format!("bad{n}.tlane"));
            fails("textDocument/semanticTokens/full", &format!("bad{n}.tlane"));
        }
    }
    let reads = view.1.borrow();
    assert!(reads.len() == 6 && reads.values().all(|reads| *reads == 2), "{reads:?}");
}

#[test]
fn data_with_the_name_of_code_is_refused_in_a_project_that_does_not_compile() {
    let mut view = InMemoryVfs::default();
    view.add("ops.py", "x = 1\n");
    view.add("rows.py", "secret");
    view.add("tl.toml", "");
    view.add("tl.lock", "");
    let read = |view: &InMemoryVfs, path| ask(view, "tensorlane/source", path, Value::Null);
    let input = "from \"ops.py\" import f\nlet rows = jsonl(\"rows.py\")\n";
    for error in ["let broken = \n", "let broken = absent(1)\n"] {
        view.add("a.tlane", format!("{input}{error}"));
        assert!(read(&view, "rows.py").unwrap_err().to_string().contains("expected a source"), "{error}");
        for shown in ["ops.py", "a.tlane", "tl.toml", "tl.lock"] {
            assert!(read(&view, shown).is_ok(), "{error} {shown}");
        }
    }
    // One with too much source is not checked, so only what is never data is shown.
    for (n, code) in ["b.py", "c.py", "d.py"].into_iter().enumerate() {
        view.add(code, vec![b'#'; TEXT_LIMIT as usize - n]);
    }
    for refused in ["rows.py", "ops.py"] {
        assert!(read(&view, refused).unwrap_err().to_string().contains("too much source"), "{refused}");
    }
    for shown in ["a.tlane", "tl.toml", "tl.lock"] {
        assert!(read(&view, shown).is_ok(), "{shown}");
    }
}

#[test]
fn names_of_broken_code_are_recovered_within_the_limit_of_compilations() {
    let mut view = InMemoryVfs::default();
    view.add("a.tlane", "type Row { x: int }\nexternal rows: Row\nlet broken = rows.\n");
    let version = Arc::<Version>::default();
    let asked = |method: &str| EditorRequest {
        path: "a.tlane".into(),
        method: method.into(),
        params: serde_json::from_value(json!({ "position": { "line": 2, "character": 18 } })).unwrap(),
    };
    let ask = |method: &str| Batch::new(&view, version.clone()).unwrap().one(&asked(method)).unwrap();
    ask("textDocument/diagnostic");
    let slots: Vec<_> = (0..4).map(|_| kept::COMPILING.enter()).collect();
    std::thread::scope(|scope| {
        let methods = ["textDocument/hover", "textDocument/completion", "textDocument/definition"];
        let asking = methods.map(|method| scope.spawn(move || ask(method)));
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(asking.iter().all(|request| !request.is_finished()));
        drop(slots);
        let [_, completion, _] = asking.map(|request| request.join().unwrap());
        assert!(completion.to_string().contains("\"x\""), "{completion}");
    });
}
