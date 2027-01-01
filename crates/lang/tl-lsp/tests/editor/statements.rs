//! Places of operations that no table names: the statement that emitted them.
use super::{at, fixtures};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const OPS: &str = "def f(x: int) -> int: return x + 1\ndef g(x: int) -> int: return x * 2\ndef total(x: list[int]) -> int: return sum(x)\n";

fn graph_of(files: &[(&str, &str)], path: &str) -> Value {
    let mut fs = InMemoryVfs::default();
    fs.add("ops.py", OPS);
    for (file, text) in files {
        fs.add(file, *text);
    }
    tl_lsp::Editor::default()
        .request(&mut Frontend::new(fixtures::no_sql), &fs, path, "tensorlane/graph", &at(0, 0))
        .unwrap()
}

fn graph(source: &str) -> Value {
    graph_of(&[("main.tlane", source)], "main.tlane")
}

fn named<'a>(nodes: &'a Value, name: &str) -> Vec<&'a Value> {
    nodes.as_array().unwrap().iter().filter(|n| n["name"] == name).collect()
}

/// The ASCII text that a node's range covers in its file.
fn text<'a>(source: &'a str, node: &Value) -> &'a str {
    let byte = |at: &Value| {
        let line = at["line"].as_u64().unwrap_or_else(|| panic!("no place: {node}")) as usize;
        let before: usize = source.split_inclusive('\n').take(line).map(str::len).sum();
        before + at["character"].as_u64().unwrap() as usize
    };
    &source[byte(&node["range"]["start"])..byte(&node["range"]["end"])]
}

#[test]
fn each_call_of_a_spreads_writers_is_at_the_statement() {
    let source = "from \"ops.py\" import f\nlet a = [{ x: 1 }]\nlet b = [{ x: 2 }]\nlet clips = [...a, ...b]\nlet takes = f(clips.x)\nlet more = clips extend { y = f(more.x) }\n";
    let graph = graph(source);
    let calls = named(&graph["nodes"], "f");
    assert_eq!(calls.len(), 2, "{graph}");
    for call in calls {
        assert_eq!(call["tables"], json!([]));
        assert_eq!((&call["path"], text(source, call)), (&json!("main.tlane"), "takes = f(clips.x)"));
    }
}

#[test]
fn an_inner_call_is_at_the_statement_around_it() {
    let source = "from \"ops.py\" import f, g\nlet x = [1]\nlet y = f(g(x.value))\nlet z = x extend { w = f(g(z.value)) }\nlet other = [3]\nlet wide = other extend {\n  first = f(wide.value)\n  second = f(g(wide.value))\n}\n";
    let graph = graph(source);
    let inner = named(&graph["nodes"], "g");
    let places: BTreeSet<_> = inner.iter().map(|n| text(source, n)).collect();
    assert_eq!(places, BTreeSet::from(["y = f(g(x.value))", "second = f(g(wide.value))"]), "{graph}");
    assert!(inner.iter().all(|n| n["path"] == "main.tlane" && n["tables"] == json!([])));
}

const LIB: &str = "from \"ops.py\" import f, g\nfn stage(rows) {\n  return f(g(rows.value))\n}\nfn outer(rows) {\n  let kept = stage(rows)\n  return f(kept.value)\n}\n";

#[test]
fn an_inner_call_of_a_fn_is_at_the_callers_statement() {
    let main = "import \"lib.tlane\" as lib\nlet x = [1]\nlet y = lib.outer(x)\n";
    for path in ["main.tlane", ""] {
        let graph = graph_of(&[("lib.tlane", LIB), ("main.tlane", main)], path);
        let [inner] = named(&graph["nodes"], "g")[..] else { panic!("{graph}") };
        assert_eq!((&inner["path"], text(main, inner)), (&json!("main.tlane"), "y = lib.outer(x)"));
        let frames = inner["expansion"].as_array().unwrap();
        assert_eq!(frames.iter().map(|f| &f["function"]).collect::<Vec<_>>(), ["outer", "stage"]);
        assert_eq!(
            (&frames[0]["call"]["file"], &frames[0]["call"]["range"]),
            (&inner["path"], &inner["range"])
        );
        assert_eq!(frames[1]["body"]["file"], "lib.tlane");
    }
}

#[test]
fn an_inner_call_in_a_loop_is_at_the_bodys_statement() {
    let looped = "loop(max_iters = 2) {\n  let state = [...start, ...next, ...far]\n  let next = f(g(state.value))\n  let far = lib.stage(next)\n  return next\n}";
    let source = format!(
        "from \"ops.py\" import f, g\nimport \"lib.tlane\" as lib\nlet start = [1]\nlet one = {looped}\nlet two = {}\n",
        looped.replace("= 2", "= 3")
    );
    let graph = graph_of(&[("lib.tlane", LIB), ("main.tlane", &source)], "main.tlane");
    let places = |table: &str| {
        let owned =
            |n: &&Value| n["tables"].as_array().unwrap().contains(&json!(format!("main.tlane:{table}")));
        let node = graph["nodes"].as_array().unwrap().iter().find(owned).unwrap();
        let inner = named(&node["body"]["nodes"], "g");
        assert!(inner.iter().all(|n| n["path"] == "main.tlane"), "{node}");
        inner.iter().map(|n| text(&source, n)).collect::<BTreeSet<_>>()
    };
    assert_eq!(places("one"), BTreeSet::from(["next = f(g(state.value))", "far = lib.stage(next)"]));
    // The second loop shares these operations, which are not written at the first one's statements there.
    let two = source[source.find("two = ").unwrap()..].trim_end();
    assert_eq!(places("two"), BTreeSet::from([two]));
}

#[test]
fn moving_a_statement_moves_its_operations_but_never_changes_them() {
    let program = |gap: &str| {
        format!(
            "import \"lib.tlane\" as lib\nfrom \"ops.py\" import f, g\n{gap}let a = [1]\nlet b = [2]\nlet rows = [...a, ...b]\nlet spread = f(rows.value)\nlet y = f(g(a.value))\nlet z = lib.outer(b)\n"
        )
    };
    let read = |source: &str| {
        let graph = graph_of(&[("lib.tlane", LIB), ("main.tlane", source)], "main.tlane");
        let nodes = graph["nodes"].as_array().unwrap().iter();
        let keys = nodes.clone().map(|n| (n["id"].to_string(), n["op_hash"].to_string()));
        let lines = nodes.map(|n| n["range"]["start"]["line"].as_u64().unwrap_or_else(|| panic!("{n}")));
        (keys.collect::<BTreeSet<_>>(), lines.collect::<Vec<_>>())
    };
    let (keys, lines) = read(&program(""));
    let (moved_keys, moved_lines) = read(&program("\n\n\n"));
    assert_eq!(keys, moved_keys);
    assert_eq!(lines.iter().map(|line| line + 3).collect::<Vec<_>>(), moved_lines);
}
