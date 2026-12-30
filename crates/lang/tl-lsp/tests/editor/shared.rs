//! Requests that share open files, and editors that share a compilation.
use super::fixtures;
use serde_json::{Value, json};
use std::cell::RefCell;
use tl_core::{Map, Result};
use tl_lang::Frontend;
use tl_leaf::Sources;
use tl_lsp::{Editor, EditorSnapshot};
use tl_source::{InMemoryVfs, Vfs};

const SOURCE: &str = r#"from "ops.py" import largest, double
let start = [5]
let first = double(start.value)
let ramp = loop(max_iters = 3) {
  let state = [...start, ...next_val]
  let current = largest(state.value group all)
  let next_val = double(current.value)
  return current
}
"#;

/// Counts how often each file is read.
struct Counted(InMemoryVfs, RefCell<Map<String, usize>>);

impl Vfs for Counted {
    fn paths(&self) -> Vec<String> {
        self.0.paths()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        *self.1.borrow_mut().entry(path.to_owned()).or_default() += 1;
        self.0.read(path)
    }
}

fn files() -> Counted {
    let mut fs = InMemoryVfs::default();
    fs.add(
        "ops.py",
        "def largest(xs: list[int]) -> int:\n    return max(xs)\n\n\ndef double(x: int) -> int:\n    return 2 * x\n",
    );
    fs.add("main.tlane", SOURCE);
    fs.add("other.tlane", "from \"ops.py\" import double\nlet two = double(1)\n");
    fs.add("tl.toml", "[run.nightly]\ntargets = [\"main.tlane:first\"]\n");
    Counted(fs, RefCell::default())
}

fn computes(graph: &Value) -> Vec<Value> {
    let nodes = graph["nodes"].as_array().unwrap();
    let inner = nodes.iter().filter_map(|node| node["body"]["nodes"].as_array()).flatten();
    nodes.iter().chain(inner).filter(|node| node["kind"] == "Compute").cloned().collect()
}

#[test]
fn every_compute_node_says_where_its_function_is() {
    let fs = files();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let graph = editor.request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &json!({})).unwrap();
    let computes = computes(&graph);
    let mut found: Vec<_> = computes.iter().map(|n| (n["name"].as_str().unwrap(), &n["source"])).collect();
    found.sort_by_key(|(name, _)| *name);
    let (double, largest) =
        (json!({"file":"ops.py","line":5,"end":6}), json!({"file":"ops.py","line":1,"end":2}));
    assert_eq!(found, [("double", &double), ("double", &double), ("largest", &largest)]);
    for node in &computes {
        let ask = json!({"node":node["id"]});
        let operation =
            editor.request(&mut compiler, &fs, "main.tlane", "tensorlane/operation", &ask).unwrap();
        assert_eq!(operation["definition"], node["source"]);
    }
    let nodes = graph["nodes"].as_array().unwrap();
    assert!(nodes.iter().filter(|n| n["kind"] != "Compute").all(|n| n.get("source").is_none()), "{graph}");
    assert_eq!(graph["presets"], json!(["nightly"]));
}

/// Every answer that the Workbench asks of a version.
fn answers(ask: &mut dyn FnMut(&str, &str, Value) -> Value) -> Vec<Value> {
    let at = json!({"textDocument":{"uri":"file:///w/main.tlane"},"position":{"line":2,"character":14}});
    let mut all = vec![ask("", "tensorlane/fileRoles", json!({}))];
    for path in ["main.tlane", "other.tlane", "main.tlane"] {
        for method in ["tensorlane/graph", "textDocument/semanticTokens/full", "textDocument/documentSymbol"]
        {
            all.push(ask(path, method, json!({})));
        }
    }
    all.push(ask("main.tlane", "textDocument/definition", at));
    all
}

#[test]
fn requests_over_open_files_read_each_once_and_answer_the_same() {
    let fs = files();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = Editor::default();
    let alone = answers(&mut |path, method, params| {
        editor.request(&mut compiler, &fs, path, method, &params).unwrap()
    });
    fs.1.borrow_mut().clear();
    let sources = Sources::new(&fs).unwrap();
    let mut editor = Editor::default();
    let together = answers(&mut |path, method, params| {
        editor.request_in(&mut compiler, &sources, path, method, &params).unwrap()
    });
    assert_eq!(alone, together);
    assert!(fs.1.borrow().values().all(|reads| *reads == 1), "{:?}", fs.1.borrow());
}

#[test]
fn editors_of_one_snapshot_share_its_compilation() {
    fn portable<T: Send + Sync>(_: &T) {}
    let fs = files();
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut first = Editor::default();
    assert!(first.snapshot().is_none());
    let expected = answers(&mut |path, method, params| {
        first.request(&mut compiler, &fs, path, method, &params).unwrap()
    });
    let snapshot = first.snapshot().unwrap();
    portable(&snapshot);
    // Whoever compiled again would find an error here.
    let refuse = |_: &str, _: &Map<String, tl_graph::Schema>| Err(tl_core::invalid("compiled again"));
    let mut never = Frontend::new(refuse);
    let mut second = Editor::from_snapshot(snapshot.clone());
    let sources = Sources::new(&fs).unwrap();
    let shared = answers(&mut |path, method, params| {
        second.request_in(&mut never, &sources, path, method, &params).unwrap()
    });
    assert_eq!(expected, shared);
    let same = second.snapshot().unwrap();
    assert!(std::ptr::eq(snapshot.compilation().unwrap(), same.compilation().unwrap()));
}

#[test]
fn a_snapshot_with_errors_keeps_its_diagnostics_and_partial_names() {
    let mut fs = files().0;
    fs.add("main.tlane", "type Row { x: int }\nexternal rows: Row\nlet broken = rows.\n");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let snapshot = EditorSnapshot::compile(&compiler, &Sources::new(&fs).unwrap()).unwrap();
    assert!(snapshot.compilation().is_none());
    let place = json!({"textDocument":{"uri":"file:///w/main.tlane"},"position":{"line":2,"character":18}});
    let mut ask = |editor: &mut Editor, method: &str| {
        editor.request(&mut compiler, &fs, "main.tlane", method, &place).unwrap()
    };
    let mut fresh = Editor::default();
    let (mut one, mut other) = (Editor::from_snapshot(snapshot.clone()), Editor::from_snapshot(snapshot));
    // The other has its document open before the first finds the names.
    let before = ask(&mut other, "textDocument/documentSymbol");
    for method in ["textDocument/diagnostic", "textDocument/completion", "textDocument/documentSymbol"] {
        let expected = ask(&mut fresh, method);
        assert_eq!(ask(&mut one, method), expected, "{method}");
        assert_eq!(ask(&mut other, method), expected, "{method}");
    }
    assert!(before.is_array(), "{before}");
}

#[test]
fn names_of_broken_code_are_recovered_once() {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", "type Row { x: int }\nexternal rows: Row\nlet broken = rows.\n");
    let sources = Sources::new(&fs).unwrap();
    let snapshot = EditorSnapshot::compile(&Frontend::new(fixtures::no_sql), &sources).unwrap();
    let recovered = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let permit = || {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    recovered.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                };
                let sources = Sources::new(&fs).unwrap();
                snapshot.recover(&mut Frontend::new(fixtures::no_sql), &sources, permit).unwrap();
            });
        }
    });
    assert_eq!(recovered.into_inner(), 1);
}
