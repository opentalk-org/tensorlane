//! `tensorlane/graph` without a path: every pipeline of the project in one answer.
use super::fixtures;
use serde_json::{Value, json};
use std::sync::{
    Barrier,
    atomic::{AtomicUsize, Ordering},
};
use tl_core::{Map, Result};
use tl_lang::Frontend;
use tl_leaf::Sources;
use tl_lsp::{ANSWER_LIMIT, Editor, EditorSnapshot};
use tl_source::{InMemoryVfs, Vfs};

/// Imports in both directions of the alphabet, functions, a loop, a pinned dependency and a file apart.
fn project() -> InMemoryVfs {
    let pin = "[deps.prep]\ngit='https://github.com/acme/prep'\nrev='v1'\n";
    let mut fs = InMemoryVfs::default();
    for (path, text) in [
        ("tl.toml", format!("{pin}[run.nightly]\ntargets=['b.tlane:rows']\n")),
        ("tl.lock", format!("{pin}sha='0123456789abcdef0123456789abcdef01234567'\n")),
        ("@prep/tl.toml", String::new()),
        ("@prep/clips.tlane", "let clips = [1, 2]\nlet unused = [4]\n".into()),
        ("ops.py", "def twice(x: int) -> int: return 2*x\ndef total(x: list[int]) -> int: return sum(x)\n".into()),
        ("a.tlane", "from \"ops.py\" import twice\nimport \"b.tlane\" as b\nlet more = b.rows extend {\n  again = twice(b.rows.value)\n}\nlet kept = b.wide\n".into()),
        ("b.tlane", "from \"ops.py\" import twice, total\nimport \"@prep/clips.tlane\" as prep\nfn stage(rows) {\n  let doubled = twice(rows.value)\n  return doubled\n}\nlet rows = stage(prep.clips)\nlet wide = rows extend {\n  scaled = twice(rows.value)\n}\nlet sum = total(rows.value group all)\n".into()),
        ("c.tlane", "from \"ops.py\" import twice, total\nimport \"b.tlane\" as b\nlet start = twice(b.sum.value)\nlet ramp = loop(max_iters = 3) {\n  let state = [...start, ...next_val]\n  let current = total(state.value group all)\n  let next_val = twice(current.value)\n  return current\n}\n".into()),
        ("d/apart.tlane", "let alone = [1]\n".into()),
    ] {
        fs.add(path, text);
    }
    fs
}

fn sorted(items: &Value, key: &str) -> Map<String, Value> {
    let items = items.as_array().unwrap();
    let found: Map<_, _> =
        items.iter().map(|item| (item[key].as_str().unwrap().to_owned(), item.clone())).collect();
    assert_eq!(found.len(), items.len(), "each is there once");
    found
}

#[test]
fn the_project_has_the_graphs_of_its_files_joined() {
    let fs = project();
    let (mut compiler, mut editor) = (Frontend::new(fixtures::no_sql), Editor::default());
    let mut graph =
        |path: &str| editor.request(&mut compiler, &fs, path, "tensorlane/graph", &json!({})).unwrap();
    let whole = graph("");
    let mut files = fs.paths();
    files.retain(|path| path.ends_with(".tlane"));
    let each = files.iter().map(|path| (path.as_str(), graph(path))).collect::<Map<_, _>>();

    // Each table once, as the file that defines it shows it.
    let mut tables = Map::new();
    for (path, graph) in &each {
        assert_eq!((&whole["deps"], &whole["presets"]), (&graph["deps"], &graph["presets"]));
        let mut own = sorted(&graph["tables"], "name");
        own.retain(|_, table| table["file"] == *path && table["imported"] == false);
        tables.extend(own);
    }
    assert_eq!(sorted(&whole["tables"], "name"), tables);
    assert_eq!(whole["deps"]["prep"]["rev"], "v1");

    // Each operation once, located where a file that shows it has it, with every table that it fills.
    let nodes = sorted(&whole["nodes"], "id");
    let mut seen = Map::<String, Vec<String>>::new();
    for graph in each.values() {
        let named = sorted(&graph["tables"], "name");
        for (id, mut node) in sorted(&graph["nodes"], "id") {
            let owners = seen.entry(id.clone()).or_default();
            for name in node["tables"].as_array().unwrap() {
                let name = name.as_str().unwrap();
                if named[name]["imported"] == false && !owners.iter().any(|known| known == name) {
                    owners.push(name.to_owned());
                }
            }
            for field in ["path", "range", "tables"] {
                node[field] = nodes[&id][field].clone();
            }
            assert_eq!(nodes[&id], node);
        }
    }
    assert_eq!(nodes.keys().collect::<Vec<_>>(), seen.keys().collect::<Vec<_>>());
    for (id, mut owners) in seen {
        owners.sort();
        assert_eq!(nodes[&id]["tables"], json!(owners), "{id}");
        let Some(path) = nodes[&id]["path"].as_str() else {
            assert!(
                each.values()
                    .all(|graph| sorted(&graph["nodes"], "id").get(&id).is_none_or(|n| n["path"].is_null()))
            );
            continue;
        };
        let there = &sorted(&each[path]["nodes"], "id")[&id];
        assert_eq!((&nodes[&id]["path"], &nodes[&id]["range"]), (&there["path"], &there["range"]), "{id}");
    }
    let place = |table: &str| {
        let id = tables[table]["row"]["node"].as_str().unwrap();
        nodes[id]["path"].as_str().unwrap()
    };
    assert_eq!(
        ["b.tlane:rows", "b.tlane:sum", "c.tlane:start", "@prep/clips.tlane:clips"].map(place),
        ["b.tlane", "b.tlane", "c.tlane", "@prep/clips.tlane"]
    );
    assert!(nodes.values().any(|node| node["body"].is_object()), "a loop keeps its body");
    assert!(nodes.values().any(|node| node["expansion"].is_array()), "a call keeps its chain");
}

#[test]
fn a_project_that_does_not_compile_has_no_graph() {
    let mut fs = project();
    fs.add("d/apart.tlane", "let alone = \n");
    let (mut compiler, mut editor) = (Frontend::new(fixtures::no_sql), Editor::default());
    let mut graph = |params: Value| editor.request(&mut compiler, &fs, "", "tensorlane/graph", &params);
    assert!(graph(json!({})).unwrap_err().to_string().contains("d/apart.tlane:"));
    let reported = graph(json!({"includeDiagnostics": true})).unwrap();
    assert_eq!(reported["diagnostic"]["file"], "d/apart.tlane");
}

/// Counts how often a file that only a graph needs again is read, by editors on any thread.
struct Counted(InMemoryVfs, AtomicUsize);

impl Vfs for Counted {
    fn paths(&self) -> Vec<String> {
        self.0.paths()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        self.1.fetch_add(usize::from(path == "c.tlane"), Ordering::Relaxed);
        self.0.read(path)
    }
}

/// How many graphs `editors` at once build of one compiled project, and one of the graphs.
fn built(fs: InMemoryVfs, editors: usize) -> (usize, Value) {
    let fs = Counted(fs, AtomicUsize::new(0));
    let sources = Sources::new(&fs).unwrap();
    let snapshot = EditorSnapshot::compile(&Frontend::new(fixtures::no_sql), &sources).unwrap();
    fs.1.store(0, Ordering::Relaxed);
    let start = Barrier::new(editors);
    let ask = || {
        let mut editor = Editor::from_snapshot(snapshot.clone());
        start.wait();
        editor.request(&mut Frontend::new(fixtures::no_sql), &fs, "", "tensorlane/graph", &json!({})).unwrap()
    };
    let mut graphs = std::thread::scope(|scope| {
        let asked = (0..editors).map(|_| scope.spawn(ask)).collect::<Vec<_>>();
        asked.into_iter().map(|editor| editor.join().unwrap()).collect::<Vec<_>>()
    });
    let graph = graphs.pop().unwrap();
    assert!(graphs.iter().all(|other| *other == graph));
    (fs.1.into_inner(), graph)
}

#[test]
fn editors_of_one_snapshot_build_the_graph_once() {
    assert_eq!(built(project(), 6).0, 1);
}

#[test]
fn a_graph_too_large_to_send_is_not_kept() {
    let mut fs = project();
    let preset = "x".repeat(ANSWER_LIMIT as usize);
    fs.add("tl.toml", format!("{}\n[run.{preset}]\ntargets=['b.tlane:rows']\n", fs.text("tl.toml").unwrap()));
    let (builds, graph) = built(fs, 2);
    assert!(graph["presets"].as_array().unwrap().contains(&json!(preset)));
    assert_eq!(builds, 2);
}
