use super::fixtures;
use serde_json::{Value, json};
use tl_lang::Frontend;
use tl_lsp::{Editor, capabilities, editor_request as request};
use tl_source::InMemoryVfs;

fn select_at(line: usize, character: usize) -> Value {
    json!({"textDocument":{"uri":"file:///workspace/graph.tlane"},"position":{"line":line,"character":character}})
}

fn query(vfs: &InMemoryVfs, method: &str, params: Value) -> Value {
    request(vfs, "graph.tlane", &format!("textDocument/{method}"), &params, None).unwrap()
}

#[test]
fn semantic_tokens_highlight_as_keyword_and_alias_declaration() {
    let mut repo = InMemoryVfs::default();
    let line = "let out = [...a, ...b] pick { id as uid, aug? as flag }";
    repo.add(
        "graph.tlane",
        format!("external a: {{ id: int, aug: bool }}\nexternal b: {{ id: int }}\n{line}"),
    );
    let tokens = query(&repo, "semanticTokens/full", json!({}));
    let legend = &capabilities()["semanticTokensProvider"]["legend"]["tokenTypes"];
    let mut found = vec![];
    let (mut row, mut col) = (0usize, 0usize);
    for chunk in tokens["data"].as_array().unwrap().as_chunks::<5>().0 {
        let n = |idx: usize| chunk[idx].as_u64().unwrap() as usize;
        row += n(0);
        col = if n(0) > 0 { n(1) } else { col + n(1) };
        if row == 2 {
            let text = line[col..col + n(2)].to_owned();
            if ["id", "as", "uid", "aug", "flag"].contains(&text.as_str()) {
                found.push((text, legend[n(3)].as_str().unwrap().to_owned(), n(4)));
            }
        }
    }
    assert_eq!(
        found,
        [
            ("id".into(), "property".into(), 0),
            ("as".into(), "keyword".into(), 0),
            ("uid".into(), "property".into(), 1),
            ("aug".into(), "property".into(), 0),
            ("as".into(), "keyword".into(), 0),
            ("flag".into(), "property".into(), 1),
        ]
    );
}

#[test]
fn completions_handle_as_clause_reusable_alias_names_and_chains() {
    let mut repo = InMemoryVfs::default();
    let header = "external a: { id: int, x: int, uid: str }\nexternal b: { y: int, uid: str }\n";
    let labels = |repo: &InMemoryVfs, col: usize| {
        let response = query(repo, "completion", select_at(2, col));
        response
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["label"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };

    // Empty completion after `as`.
    for tail in ["let out = a pick { id as ", "let out = a pick { id as u"] {
        repo.add("graph.tlane", format!("{header}{tail}"));
        assert_eq!(labels(&repo, tail.len()), Vec::<String>::new(), "{tail}");
    }

    // Suggest `as` after source column or `?` in pick (and not in omit).
    for tail in ["let out = a pick { id ", "let out = a pick { id a", "let out = [...a, ...b] pick { x? "] {
        repo.add("graph.tlane", format!("{header}{tail}"));
        assert_eq!(labels(&repo, tail.len()), ["as"], "{tail}");
    }

    // Source column whose name was used as an earlier alias remains offered.
    let tail = "let out = a pick { id as uid, ";
    repo.add("graph.tlane", format!("{header}{tail}"));
    assert_eq!(labels(&repo, tail.len()), ["uid", "x"]);

    // Chained pick sees the renamed column.
    let tail = "let out = a pick { id as uid } pick { ";
    repo.add("graph.tlane", format!("{header}{tail}"));
    assert_eq!(labels(&repo, tail.len()), ["uid"]);

    // Per-writer spread rename aligns columns for shared pick.
    let tail = "let out = [...a pick { x as id }, ...b pick { y as id }] pick { ";
    repo.add("graph.tlane", format!("{header}{tail}"));
    assert_eq!(labels(&repo, tail.len()), ["id"]);

    // Incomplete dot completion after renamed binding exposes alias.
    let source = format!("{header}let v = a pick {{ id as uid }}\nlet out = v.");
    repo.add("graph.tlane", source);
    let response = query(&repo, "completion", select_at(3, "let out = v.".len()));
    let got: Vec<_> = response.as_array().unwrap().iter().map(|i| i["label"].as_str().unwrap()).collect();
    assert_eq!(got, ["uid"]);
}

#[test]
fn hover_definition_and_file_rename_respect_pick_aliases() {
    let mut repo = InMemoryVfs::default();
    let line2 = "let uid = [99]";
    let line3 = "let v = a pick { id as uid }";
    let line4 = "let w = v extend { copy = f(v.uid) }";
    let line5 = "let c = a pick { name, id as tmp } omit { tmp }";
    repo.add(
        "graph.tlane",
        format!("external a: {{ id: int, name: str }}\nfrom \"ops.py\" import f\n{line2}\n{line3}\n{line4}\n{line5}"),
    );
    repo.add("ops.py", "def f(x: int) -> int: return x\n");
    let mut editor = Editor::default();
    let mut frontend = Frontend::new(fixtures::no_sql);
    let mut req =
        |method, params: Value| editor.request(&mut frontend, &repo, "graph.tlane", method, &params).unwrap();

    // Source column jumps to external a.id.
    let src_pos = select_at(3, line3.find("id").unwrap() + 1);
    assert_eq!(
        req("textDocument/definition", src_pos)["range"]["start"],
        json!({"line": 0, "character": 14})
    );

    // Alias hover shows renamed column, not top-level `let uid`.
    let alias_pos = select_at(3, line3.find("uid").unwrap() + 1);
    let hover = req("textDocument/hover", alias_pos)["contents"]["value"].as_str().unwrap().to_owned();
    assert!(hover.contains("v.uid") && hover.contains("int"), "{hover}");

    // Reference `v.uid` resolves to the alias declaration in line 3.
    let ref_pos = select_at(4, line4.find("uid").unwrap() + 1);
    let def = req("textDocument/definition", ref_pos);
    assert_eq!(def["range"]["start"], json!({"line": 3, "character": line3.find("uid").unwrap()}));

    // Chained `omit { tmp }` resolves source `tmp` back to `a.id`.
    let omit_pos = select_at(5, line5.rfind("tmp").unwrap() + 1);
    let omit_def = req("textDocument/definition", omit_pos);
    assert_eq!(omit_def["range"]["start"], json!({"line": 0, "character": 14}), "{omit_def}");

    // Renaming top-level `uid` must not touch `as uid` or `v.uid`.
    let mut rename = select_at(2, 5);
    rename["newName"] = json!("other_uid");
    let edits = req("textDocument/rename", rename);
    let changes = edits["changes"]["file:///workspace/graph.tlane"].as_array().unwrap();
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!(changes[0]["range"]["start"], json!({"line": 2, "character": 4}));
}
