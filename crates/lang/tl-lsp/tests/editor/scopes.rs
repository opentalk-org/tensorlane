//! Names of a `fn`, a `loop` or a field are never the table that is spelled alike.
use super::{at, fixtures};
use serde_json::{Value, json};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

const SOURCE: &str = r#"from "ops.py" import double, largest, pair, scaled
let rows = [{ value: 1, state: 2 }]
let state = [3]
let low = [4]
let factor = [5]
let other = [6]
fn stage(rows) {
  let state = double(rows.value)
  let kept = rows pick { value }
  let read = scaled(other.value, factor = 2) extend { factor = double(state.value) }
  let split = other extend { (low, high) = pair(other.value) }
  return read
}
let ramp = loop(max_iters = 3) until state.value >= 20 {
  let state = [...other, ...grown]
  let grown = double(state.value)
  let seen = double(low.value) extend { low = double(other.value) }
  return state
}
let made = [{ low: 1, high: 2 }]
let sum = largest(state.value group all)
let picked = rows pick { state }
let staged = stage(rows)
fn looped(other) {
  return loop(max_iters = 2) {
    let low = [...other, ...next]
    let next = double(low.value)
    return next
  }
}
let last = looped(factor)
"#;

fn files() -> InMemoryVfs {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", SOURCE);
    fs.add(
        "ops.py",
        "def double(x: int) -> int: return 2 * x\ndef largest(xs: list[int]) -> int: return max(xs)\ndef pair(x: int) -> tuple[int, int]: return x, x\ndef scaled(x: int, factor: int) -> int: return x * factor\n",
    );
    fs
}

/// The answers for the `nth` occurrence of `word` in the line that starts with `line`.
fn ask(line: &str, word: &str, nth: usize) -> impl Fn(&str) -> Value {
    let row = SOURCE.lines().position(|l| l.trim_start().starts_with(line)).unwrap();
    let text = SOURCE.lines().nth(row).unwrap();
    let col = text.match_indices(word).nth(nth).unwrap_or_else(|| panic!("{word} in {text}")).0;
    let fs = files();
    move |method| {
        let mut compiler = Frontend::new(fixtures::no_sql);
        tl_lsp::Editor::default()
            .request(&mut compiler, &fs, "main.tlane", method, &at(row, col + 1))
            .unwrap()
    }
}

#[test]
fn locals_and_fields_do_not_resolve_to_a_table_with_their_name() {
    for (line, word, nth) in [
        ("fn stage", "rows", 0),
        ("let state = double", "state", 0),
        ("let state = double", "rows", 0),
        ("let state = double", "value", 0),
        ("let kept", "rows", 0),
        ("let kept", "value", 0),
        ("let read", "factor", 0),
        ("let read", "factor", 1),
        ("let read", "state", 0),
        ("let split", "low", 0),
        ("let ramp", "state", 0),
        ("let state = [...", "state", 0),
        ("let grown", "state", 0),
        ("let seen", "low", 1),
        ("return state", "state", 0),
        ("let made", "low", 0),
        ("fn looped", "other", 0),
        ("let low = [...", "low", 0),
        ("let low = [...", "other", 0),
        ("let next", "low", 0),
    ] {
        let answer = ask(line, word, nth);
        for method in ["tensorlane/target", "textDocument/hover", "textDocument/prepareRename"] {
            assert_eq!(answer(method), Value::Null, "{method}: {word} #{nth} in {line}");
        }
    }
}

#[test]
fn tables_of_the_file_resolve_in_bodies_and_next_to_them() {
    for (line, word, nth, key, column) in [
        ("let state = [3]", "state", 0, "state", None),
        ("let read", "other", 0, "other", None),
        ("let read", "value", 0, "other", Some("value")),
        ("let state = [...", "other", 0, "other", None),
        ("let seen", "low", 0, "low", None),
        ("let seen", "value", 0, "low", Some("value")),
        ("let ramp", "ramp", 0, "ramp", None),
        ("let sum", "state", 0, "state", None),
        ("let sum", "value", 0, "state", Some("value")),
        ("let picked", "state", 0, "rows", Some("state")),
        ("let staged", "rows", 0, "rows", None),
        ("let last", "factor", 0, "factor", None),
    ] {
        let answer = ask(line, word, nth);
        let target = answer("tensorlane/target");
        assert_eq!(target["key"], format!("main.tlane:{key}"), "{word} #{nth} in {line}: {target}");
        assert_eq!(target["column"], json!(column), "{word} #{nth} in {line}");
        assert!(answer("textDocument/hover").is_object(), "{word} #{nth} in {line}");
    }
}

#[test]
fn a_rename_leaves_the_locals_of_a_loop_alone() {
    let mut params = at(2, 5);
    params["newName"] = json!("fresh");
    let mut compiler = Frontend::new(fixtures::no_sql);
    let edits = tl_lsp::Editor::default()
        .request(&mut compiler, &files(), "main.tlane", "textDocument/rename", &params)
        .unwrap();
    let edits = edits["changes"]["file:///workspace/main.tlane"].as_array().unwrap();
    let sum = SOURCE.lines().position(|l| l.starts_with("let sum")).unwrap();
    let lines = edits.iter().map(|e| e["range"]["start"]["line"].as_u64().unwrap()).collect::<Vec<_>>();
    assert_eq!(lines, [2, sum as u64], "{edits:?}");
}

#[test]
fn a_rename_leaves_columns_that_an_extend_unpacks_alone() {
    let source = "from \"ops.py\" import double, pair\nlet low = [4]\nlet high = [5]\nlet split = low extend { (low, high) = pair(low.value) }\nlet more = double(high.value)\n";
    let mut fs = files();
    fs.add("main.tlane", source);
    let extend = source.lines().nth(3).unwrap();
    for (line, sites) in [
        (1, vec![(1, 4), (3, extend.find("low").unwrap()), (3, extend.rfind("low").unwrap())]),
        (2, vec![(2, 4), (4, "let more = double(".len())]),
    ] {
        let mut params = at(line, 5);
        params["newName"] = json!("fresh");
        let edits = tl_lsp::Editor::default()
            .request(&mut Frontend::new(fixtures::no_sql), &fs, "main.tlane", "textDocument/rename", &params)
            .unwrap();
        let edits = edits["changes"]["file:///workspace/main.tlane"].as_array().unwrap();
        let starts = edits.iter().map(|e| e["range"]["start"].clone()).collect::<Vec<_>>();
        let expected = sites.iter().map(|(l, c)| json!({"line": l, "character": c})).collect::<Vec<_>>();
        assert_eq!(starts, expected);
    }
}

#[test]
fn a_field_behind_a_wildcard_is_not_a_table_and_a_type_still_is_a_type() {
    let mut fs = InMemoryVfs::default();
    fs.add("parts/a.tlane", "let scores = [1]\n");
    fs.add("parts/b.tlane", "let scores = [2]\n");
    let all = "let all_scores = [...parts.*.scores]";
    let typed = "let typed: Score = [{ id: 1 }]";
    fs.add(
        "main.tlane",
        format!(
            "import \"parts/*.tlane\" as parts\ntype Score {{ id: int }}\nlet scores = [3]\n{all}\n{typed}\n"
        ),
    );
    let mut compiler = Frontend::new(fixtures::no_sql);
    let mut editor = tl_lsp::Editor::default();
    let mut request = |method, pos| editor.request(&mut compiler, &fs, "main.tlane", method, &pos).unwrap();
    let field = at(3, all.rfind("scores").unwrap() + 1);
    assert_eq!(request("tensorlane/target", field.clone()), Value::Null);
    assert_eq!(request("textDocument/hover", field), Value::Null);
    let hover = request("textDocument/hover", at(4, typed.find("Score").unwrap() + 1));
    assert!(hover["contents"]["value"].as_str().unwrap().contains("**type** `Score`"), "{hover}");
}
