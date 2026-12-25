use super::{Editor, Value, fs, json};

const SOURCE: &str = r#"import "models/*.tlane" as sources
let nums = [1]
let first = sources.seed.nums
let second = sources . seed /* gap */ . nums
let third = sql`SELECT value FROM ${sources . seed . nums}`
let fourth = sql`SELECT value FROM ${ /* nums */ nums }`
"#;

fn project() -> Editor {
    let mut editor = Editor::launch(true, |root, _| {
        fs::create_dir_all(root.join("models/deeper")).unwrap();
        fs::write(root.join("models/seed.tlane"), "let nums = [2]").unwrap();
        fs::write(root.join("models/deeper/seed.tlane"), "let wrong = [3]").unwrap();
        fs::write(root.join("main.tlane"), SOURCE).unwrap();
    });
    editor.diagnostics(10);
    assert_eq!(editor.reply(10)["result"]["items"], json!([]));
    editor
}

fn request(editor: &mut Editor, method: &str, line: usize, character: usize) -> Value {
    let params = json!({
        "textDocument":{"uri":editor.uri},
        "position":{"line":line,"character":character},
        "context":{"includeDeclaration":true},
        "newName":"fresh",
    });
    editor.send(json!({"id":20,"method":format!("textDocument/{method}"),"params":params}));
    let reply = editor.reply(20);
    assert!(reply.get("error").is_none(), "unexpected {method} failure: {reply}");
    reply["result"].clone()
}

#[test]
fn glob_completion_stays_in_the_matched_directory() {
    let mut editor = project();
    let items = request(&mut editor, "completion", 2, "let first = sources.seed.".len());
    let names = items.as_array().unwrap().iter().map(|i| i["label"].as_str().unwrap()).collect::<Vec<_>>();
    assert_eq!(names, ["nums"], "glob scope leaked or omitted a table");
    editor.stop();
}

#[test]
fn qualified_columns_and_splices_resolve_the_same_glob_member() {
    let mut editor = project();
    let target = editor.uri.replace("/main.tlane", "/models/seed.tlane");
    for line in [3, 4, 2] {
        let col = SOURCE.lines().nth(line).unwrap().rfind("nums").unwrap() + 1;
        let definition = request(&mut editor, "definition", line, col);
        assert_eq!(definition["uri"], target, "wrong glob target on line {line}");
        assert_eq!(definition["range"]["start"], json!({"line":0,"character":4}));
        let hover = request(&mut editor, "hover", line, col);
        assert!(hover["contents"]["value"].as_str().unwrap().contains("**table** `sources.seed.nums`"));
        let edits = request(&mut editor, "rename", line, col);
        let changes = &edits["changes"];
        assert_eq!(changes[&target].as_array().unwrap().len(), 1);
        let edits = changes[&editor.uri].as_array().unwrap();
        assert_eq!(edits.len(), 3);
        for (edit, row) in edits.iter().zip([2, 3, 4]) {
            assert_eq!(edit["newText"], "fresh");
            let expected = SOURCE.lines().nth(row).unwrap().rfind("nums").unwrap();
            assert_eq!(edit["range"]["start"], json!({"line":row,"character":expected}));
        }
    }
    editor.stop();
}

#[test]
fn sql_splice_comments_are_not_table_references() {
    let mut editor = project();
    let line = SOURCE.lines().nth(5).unwrap();
    let hover = request(&mut editor, "hover", 5, line.find("nums").unwrap() + 1);
    assert!(hover.is_null(), "SQL comment resolved to a table: {hover}");
    let refs = request(&mut editor, "references", 1, 5);
    let locations = refs.as_array().unwrap();
    assert_eq!(locations.len(), 2, "wrong reference count: {refs}");
    let col = line.rfind("nums").unwrap();
    assert_eq!(locations[1]["range"]["start"], json!({"line":5,"character":col}));
    editor.stop();
}

#[test]
fn all_invocation_options_are_offered_while_typing() {
    let mut editor = Editor::start(|root, _| {
        fs::write(root.join("main.tlane"), "let out = transform(rows, @").unwrap();
    });
    let items = request(&mut editor, "completion", 0, "let out = transform(rows, @".len());
    let mut names =
        items.as_array().unwrap().iter().map(|i| i["label"].as_str().unwrap()).collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, ["batch", "key", "order", "ranks"], "missing invocation option");
    editor.stop();
}
