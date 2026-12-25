use super::{query, sources};
use serde_json::json;
use tl_source::InMemoryVfs;

#[test]
fn argument_hints_skip_names_the_argument_already_shows() {
    let mut fs = InMemoryVfs::default();
    fs.add(
        "ops.py",
        "def cut(audio: bytes, source_id: str, min_duration_s: float) -> bytes:\n    return audio\n",
    );
    fs.add(
        "graph.tlane",
        r#"from "ops.py" import cut
external src: { audio: bytes, id: str }
let min_duration = 0.4
let clips = cut(src.audio, src.id, min_duration)"#,
    );
    let hints = query(&fs, "inlayHint", json!({}));
    let labels: Vec<_> =
        hints.as_array().unwrap().iter().filter(|h| h["kind"] == 2).map(|h| h["label"].clone()).collect();
    // `src.audio` and `min_duration` already name their parameter; `src.id` does not.
    assert_eq!(labels, [json!("source_id:")], "{hints}");
}

#[test]
fn tlane_function_hover_shows_its_whole_definition() {
    // `summarize` in `loop(...) { let a = summarize(vals) }` on line 6.
    let vfs = sources();
    let params =
        json!({"textDocument":{"uri":"file:///workspace/graph.tlane"},"position":{"line":6,"character":40}});
    let value = query(&vfs, "hover", params)["contents"]["value"].as_str().unwrap().to_owned();
    assert_eq!(value, "```tlane\nfn summarize(input) { return input }\n```", "{value}");
}

#[test]
fn function_symbols_span_their_whole_definition() {
    // `fn summarize(input) { return input }` is line 4 of the fixture.
    let symbols = query(&sources(), "documentSymbol", json!({}));
    let summarize = symbols.as_array().unwrap().iter().find(|s| s["name"] == "summarize").unwrap();
    assert_eq!(summarize["selectionRange"]["start"], json!({"line":4,"character":3}), "{summarize}");
    assert_eq!(summarize["range"]["start"], json!({"line":4,"character":0}), "{summarize}");
    assert_eq!(summarize["range"]["end"], json!({"line":4,"character":36}), "{summarize}");
}

#[test]
fn python_function_hover_shows_its_code() {
    let mut fs = InMemoryVfs::default();
    fs.add(
        "ops.py",
        "import math\n\n\ndef cut(audio: bytes) -> bytes:\n    \"\"\"Trim silence.\"\"\"\n    n = len(audio)\n\n    return audio[:n]\n\n\ndef other(x: int) -> int:\n    return x\n",
    );
    fs.add(
        "graph.tlane",
        "from \"ops.py\" import cut\nexternal src: { audio: bytes }\nlet clips = cut(src.audio)",
    );
    let params =
        json!({"textDocument":{"uri":"file:///workspace/graph.tlane"},"position":{"line":2,"character":13}});
    let value = query(&fs, "hover", params)["contents"]["value"].as_str().unwrap().to_owned();
    let code = "```python\ndef cut(audio: bytes) -> bytes:\n    \"\"\"Trim silence.\"\"\"\n    n = len(audio)\n\n    return audio[:n]\n```";
    assert!(value.contains(code), "{value}");
    // The docstring is in the code, not repeated; the next function is not shown.
    assert_eq!(value.matches("Trim silence.").count(), 1, "{value}");
    assert!(!value.contains("def other"), "{value}");
}

#[test]
fn graph_sql_nodes_carry_their_compiled_query() {
    // The Workbench previews a `sql` line from the query the compiler keeps.
    let fs = crate::repo("external raw: { id: int }\nlet view = sql`select id from ${raw} where id > 1`\n");
    let mut compiler = tl_lang::Frontend::new(|_: &str, inputs: &tl_core::Map<String, tl_graph::Schema>| {
        Ok(inputs.values().next().unwrap().clone())
    });
    let graph = tl_lsp::Editor::default()
        .request(&mut compiler, &fs, "main.tlane", "tensorlane/graph", &crate::at(0, 0))
        .unwrap();
    let sql = graph["nodes"].as_array().unwrap().iter().find(|n| n["kind"] == "Sql").unwrap();
    let query = sql["query"].as_str().unwrap();
    assert_eq!(query, r#"SELECT id FROM "$in0" WHERE id > 1"#);
}

#[test]
fn python_hover_keeps_a_signature_that_spans_lines() {
    // The `) -> ...:` line sits at the `def`'s indentation; the body follows it.
    let mut fs = InMemoryVfs::default();
    fs.add("ops.py", "def cut(\n    audio: bytes, n: int\n) -> bytes:\n    return audio[:n]\n\n\ndef other(x: int) -> int:\n    return x\n");
    fs.add("graph.tlane", "from \"ops.py\" import cut\nexternal src: { audio: bytes, n: int }\nlet clips = cut(src.audio, src.n)");
    let params =
        json!({"textDocument":{"uri":"file:///workspace/graph.tlane"},"position":{"line":2,"character":13}});
    let value = query(&fs, "hover", params)["contents"]["value"].as_str().unwrap().to_owned();
    let code = "```python\ndef cut(\n    audio: bytes, n: int\n) -> bytes:\n    return audio[:n]\n```";
    assert!(value.contains(code), "{value}");
    assert!(!value.contains("def other"), "{value}");
}
