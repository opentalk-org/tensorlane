use serde_json::{Value, json};
use tl_core::Map;
use tl_lsp::{capabilities, editor_request as request};
use tl_source::{InMemoryVfs, Vfs};

// What hovers and inlay hints show beside the code.
mod display;
// Which files can change results (`tensorlane/fileRoles`).
mod roles;

fn sources() -> InMemoryVfs {
    let mut vfs = InMemoryVfs::default();
    vfs.add("ops/data.tlane", "type Root { key id: str }\nexternal base: Root");
    vfs.add(
        "graph.tlane",
        r#"import "ops/data.tlane" as src
from "ops.py" import F, G
op configured = F()
deterministic actor cached = G()
fn summarize(input) { return input }
let vals = src.base extend { temp hidden = configured(vals.id) }
let model = loop(max_iters=5) { let a = summarize(vals) }
tune configured { retries = 2 }
let label = "🌳" // UTF16
let global = configured(vals group all)
let groups = configured(vals group by vals.id, @batch=3)
let vector = configured(vals, @batch<=10)
let parts = configured(vals, @ranks=2)
let joined = configured(vals, src.base cogroup by vals.id==src.base.id and vals.hidden==src.base.id)
let visible = sql`SELECT 'ß', length(id), id
FROM ${src.base}`"#,
    );
    vfs
}
fn query(vfs: &InMemoryVfs, method: &str, params: Value) -> Value {
    request(vfs, "graph.tlane", &format!("textDocument/{method}"), &params, None).unwrap()
}

#[test]
fn semantic_tokens_cover_dsl_and_sql_in_utf16() {
    let vfs = sources();
    let src = vfs.text("graph.tlane").unwrap();
    let tokens = query(&vfs, "semanticTokens/full", json!({}));
    let capabilities = capabilities();
    let legend = &capabilities["semanticTokensProvider"]["legend"]["tokenTypes"];
    let mut items = Map::new();
    let (mut line, mut col) = (0, 0);
    for chunk in tokens["data"].as_array().unwrap().as_chunks::<5>().0 {
        let n = |idx: usize| chunk[idx].as_u64().unwrap() as usize;
        line += n(0);
        col = if n(0) > 0 { n(1) } else { col + n(1) };
        let utf16 = src.lines().nth(line).unwrap().encode_utf16().skip(col).take(n(2)).collect::<Vec<_>>();
        let name = String::from_utf16(&utf16).unwrap();
        if legend[n(3)] == "keyword" {
            assert_eq!(n(4), 0, "unexpected declaration on {name}");
        }
        items.insert(name, legend[n(3)].as_str().unwrap());
    }
    for (name, kind) in [
        ("src", "namespace"),
        ("hidden", "temp"),
        ("configured", "op"),
        ("summarize", "function"),
        ("cached", "actor"),
        ("model", "loop"),
        ("retries", "tune"),
        ("SELECT", "sqlKeyword"),
        ("length", "sqlFunction"),
        ("let", "storageKeyword"),
        ("sql", "storageKeyword"),
        ("id", "sqlColumn"),
        ("src.base", "table"),
        ("// UTF16", "comment"),
        ("extend", "keyword"),
        ("all", "keyword"),
        ("by", "keyword"),
        ("group", "keyword"),
        ("cogroup", "keyword"),
        ("==", "operator"),
        ("and", "keyword"),
        ("batch", "keyword"),
        ("<=", "operator"),
        ("ranks", "keyword"),
    ] {
        assert_eq!(items[name], kind, "{name}");
    }
}

#[test]
fn token_delta_matches_changed_snapshot() {
    let mut vfs = sources();
    let initial = query(&vfs, "semanticTokens/full", json!({}));
    let params = json!({"previousResultId":initial["resultId"]});
    let same = query(&vfs, "semanticTokens/full/delta", params.clone());
    assert_eq!(same["edits"], json!([]));
    vfs.add("graph.tlane", "let label = 5");
    let changed = query(&vfs, "semanticTokens/full/delta", params);
    let next = query(&vfs, "semanticTokens/full", json!({}));
    assert_eq!(changed["resultId"], next["resultId"]);
    assert_eq!(changed["edits"][0]["deleteCount"], initial["data"].as_array().unwrap().len());
    assert_eq!(changed["edits"][0]["data"], next["data"]);
}

#[test]
fn imported_definition_hover_and_hints() {
    let vfs = sources();
    let params =
        json!({"textDocument":{"uri":"file:///workspace/graph.tlane"},"position":{"line":5,"character":17}});
    let def = query(&vfs, "definition", params.clone());
    assert_eq!(def["uri"], "file:///workspace/ops/data.tlane");
    assert_eq!(def["range"]["start"], json!({"line":1,"character":9}));
    assert!(query(&vfs, "hover", params)["contents"]["value"].as_str().unwrap().contains("src.base"));
    let hints = query(&vfs, "inlayHint", json!({}));
    assert_eq!(hints[0]["label"], ": str");
}

#[test]
fn diagnostics_and_formatting_follow_current_vfs() {
    let mut vfs = sources();
    let edits = query(&vfs, "formatting", json!({}));
    assert!(edits[0]["newText"].as_str().unwrap().contains("  temp hidden ="));
    assert_eq!(query(&vfs, "diagnostic", json!({}))["items"], json!([]));
    vfs.add("graph.tlane", "// 🌳\nlet bad = #");
    let diagnostic = query(&vfs, "diagnostic", json!({}));
    assert_eq!(diagnostic["items"][0]["range"]["start"], json!({"line":1,"character":10}));
}

#[test]
fn external_fields_and_extended_columns_have_distinct_definitions() {
    let mut repo = InMemoryVfs::default();
    repo.add("graph.tlane", "external orders: { key id:str amount:int }\nlet paid = orders extend { fee = calculate(orders.amount) }\nlet total = sum(paid.fee group all)");
    let a = query(&repo, "definition", json!({"position":{"line":1, "character":51}}));
    assert_eq!(a["range"]["start"], json!({"line":0,"character":30}));
    let b = query(&repo, "definition", json!({"position":{"line":2, "character":22}}));
    assert_eq!(b["range"]["start"], json!({"line":1,"character":27}));
}

#[test]
fn sql_qualified_columns_use_the_same_source_as_the_query() {
    let mut fs = InMemoryVfs::default();
    let sql = "let query = sql`SELECT s.score, 's.score' FROM ${samples} AS s`";
    fs.add("graph.tlane", format!("external samples: {{ score: float }}\n{sql}"));
    let at = |col| json!({"position":{"line":1,"character":col}});
    let nav = query(&fs, "definition", at(sql.find("score").unwrap() + 1));
    assert_eq!(nav["range"]["start"]["line"], 0, "{nav}");
    assert!(query(&fs, "definition", at(sql.rfind("score").unwrap() + 1)).is_null());
}

#[test]
fn contextual_help_is_local_and_names_follow_the_active_call() {
    let mut fs = InMemoryVfs::default();
    fs.add("ops.py", "def score(x: int, factor: int = 2) -> int:\n    \"\"\"Scale one integer.\"\"\"\n    return x * factor\n");
    fs.add(
        "graph.tlane",
        r#"from "ops.py" import score
let xs = [1,2]
let first = score(xs, factor = 4)
let second = score(factor = 3, x = xs)
let last = score(
  xs,
  @batch<=4,
)
// group"#,
    );
    let at = |line, col| json!({"position":{"line":line,"character":col}});
    let hover = |line, col| query(&fs, "hover", at(line, col))["contents"]["value"].clone();
    assert!(hover(2, 14).as_str().unwrap().contains("Scale one integer"));
    assert!(hover(6, 4).as_str().unwrap().contains("logical windows"));
    assert!(hover(8, 5).is_null());
    let sig = query(&fs, "signatureHelp", at(3, 28));
    assert_eq!(sig["activeParameter"], 1, "{sig}");
    let completions = query(&fs, "completion", at(5, 5));
    assert!(completions.as_array().unwrap().iter().any(|c| c["label"] == "factor = "));
    let hints = query(&fs, "inlayHint", json!({}));
    let arguments: Vec<_> = hints.as_array().unwrap().iter().filter(|h| h["kind"] == 2).collect();
    assert!(arguments.iter().any(|h| h["label"] == "x:" && h["position"]["line"] == 2));
    assert!(!arguments.iter().any(|h| h["position"]["line"] == 3));
    let folds = query(&fs, "foldingRange", json!({}));
    assert!(folds.as_array().unwrap().iter().any(|r| r["startLine"] == 4 && r["endLine"] == 6));
}

#[test]
fn syntax_quick_fix_requires_a_valid_repair() {
    let mut fs = InMemoryVfs::default();
    let request = json!({"textDocument":{"uri":"file:///graph.tlane"},
        "context":{"diagnostics":[{"source":"tensorlane","code":"syntax",
            "range":{"start":{"line":0,"character":12}}}]}});
    fs.add("graph.tlane", "let x = [1,2");
    let actions = query(&fs, "codeAction", request.clone());
    assert_eq!(actions[0]["edit"]["changes"]["file:///graph.tlane"][0]["newText"], "]");
    fs.add("graph.tlane", "let x = [1,(");
    assert_eq!(query(&fs, "codeAction", request), json!([]));
}

use crate::fixtures;

fn select_at(line: usize, character: usize) -> Value {
    json!({"textDocument":{"uri":"file:///workspace/graph.tlane"},"position":{"line":line,"character":character}})
}

#[test]
fn incomplete_projections_use_only_available_writer_fields() {
    let mut repo = InMemoryVfs::default();
    repo.add("src/a.tlane", "external rows: {id:int text:str private:str}");
    repo.add("src/b.tlane", "external rows: {id:int text:str extra:int}");
    let header = "import \"src/*.tlane\" as src\nexternal data: { id:int text:str private:str }\n";
    for (tail, expected) in [
        ("let out = data pick { ", vec!["id", "private", "text"]),
        ("let out = data pick { id, te", vec!["private", "text"]),
        ("let out = data omit {private} pick { id, ", vec!["text"]),
        ("let out = data extend { num = score(data.id) } pick { id, num } omit { ", vec!["id", "num"]),
        ("let out = [...src.a.rows omit { ", vec!["id", "private", "text"]),
        ("let out = [...src.*.rows] pick { ", vec!["id", "text", "extra?", "private?"]),
        ("let out = [...data omit { text }, ...src.a.rows] pick { ", vec!["id", "private", "text?"]),
        ("let out = [...data omit { text }, ...data] pick { ", vec!["id", "private", "text?"]),
        ("let out = [...src.*.rows] pick { extra?, id, ", vec!["text", "private?"]),
        ("let out = [...src.*.rows] pick { extra?, id } pick { ", vec!["id", "extra?"]),
        (
            "let out = [...src.*.rows] pick { extra?, id } extend { x = score(data.id) } pick { ",
            vec!["extra", "id", "x"],
        ),
        ("let out = [...src.*.rows] omit { ", vec!["id", "text"]),
        ("let out = [...src.*.rows pick { ", vec!["id", "text"]),
        ("let out = [...", vec!["data", "src.a.rows", "src.b.rows"]),
        ("let out = [...src.", vec!["a.rows", "b.rows"]),
        ("let out = [...src.*.", vec!["rows"]),
        ("let out = [...src.a.r", vec!["rows"]),
    ] {
        repo.add("graph.tlane", format!("{header}{tail}"));
        let response = query(&repo, "completion", select_at(2, tail.len()));
        let labels = response
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["label"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(labels, expected, "{tail}");
        for item in response.as_array().unwrap() {
            if let Some(name) = item["label"].as_str().unwrap().strip_suffix('?') {
                assert_eq!(item["insertText"], item["label"]);
                assert_eq!(item["filterText"], name);
            }
        }
    }
}

#[test]
fn projection_hover_and_go_to_definition_resolve_individual_and_shared_fields() {
    let mut repo = InMemoryVfs::default();
    let line = "let output = [...a omit { private }, ...b] pick { id }";
    repo.add(
        "graph.tlane",
        format!("external a: {{ private:str id:int }}\nexternal b: {{ id:int }}\n{line}"),
    );
    let find = |name: &str| select_at(2, line.find(name).unwrap() + 1);
    let links = query(&repo, "definition", find("id"));
    assert_eq!(links[0]["range"]["start"]["line"], 0, "{links}");
    assert_eq!(links[1]["range"]["start"]["line"], 1, "{links}");
    let hover = query(&repo, "hover", find("id"))["contents"]["value"].clone();
    assert!(hover.as_str().unwrap().contains("a.id: int") && hover.as_str().unwrap().contains("b.id: int"));
    let origin = query(&repo, "definition", find("private"));
    assert_eq!(origin["range"]["start"], select_at(0, 14)["position"]);
    for (token, text) in [("pick", "every writer"), ("omit", "Remove"), ("...", "Append rows")] {
        let hover = query(&repo, "hover", find(token));
        assert!(hover["contents"]["value"].as_str().unwrap().contains(text), "{hover}");
    }
}

#[test]
fn contextual_projection_keywords_and_fields_do_not_shadow_bindings() {
    let mut repo = InMemoryVfs::default();
    let line = "let out = pick pick { pick, omit } omit { omit }";
    repo.add("graph.tlane", format!("external source: {{pick:int omit:int}}\nlet pick=source\n{line}"));
    let mut editor = tl_lsp::Editor::default();
    let mut frontend = tl_lang::Frontend::new(fixtures::no_sql);
    let mut request =
        |method, params: Value| editor.request(&mut frontend, &repo, "graph.tlane", method, &params).unwrap();
    let report = request("textDocument/diagnostic", select_at(0, 0));
    assert!(report["items"].as_array().unwrap().iter().all(|d| d["severity"] != 1), "{report}");
    let keyword = select_at(2, line.find("pick {").unwrap() + 1);
    assert!(request("textDocument/definition", keyword.clone()).is_null());
    let keyword_hover = request("textDocument/hover", keyword);
    assert!(keyword_hover["contents"]["value"].as_str().unwrap().contains("every writer"));
    let column = select_at(2, line.rfind("pick").unwrap() + 1);
    let target = request("tensorlane/target", column);
    assert_eq!(target["column"], "pick", "{target}");
    let mut rename = select_at(1, 5);
    rename["newName"] = json!("fresh");
    let edits = request("textDocument/rename", rename);
    let changes = edits["changes"]["file:///workspace/graph.tlane"].as_array().unwrap();
    assert_eq!(changes.len(), 2, "{changes:?}");
    assert_eq!(changes[1]["range"]["start"], select_at(2, line.find("pick").unwrap())["position"]);
    let tokens = query(&repo, "semanticTokens/full", json!({}));
    let mut roles = vec![];
    let legend = &capabilities()["semanticTokensProvider"]["legend"]["tokenTypes"];
    let mut row = 0;
    for chunk in tokens["data"].as_array().unwrap().as_chunks::<5>().0 {
        row += chunk[0].as_u64().unwrap();
        if row == 2 && chunk[2] == 4 {
            roles.push(legend[chunk[3].as_u64().unwrap() as usize].as_str().unwrap());
        }
    }
    assert_eq!(roles, ["table", "keyword", "property", "property", "keyword", "property"]);
}

#[test]
fn projection_errors_come_from_the_checked_snapshot() {
    let mut repo = InMemoryVfs::default();
    let mut compiler = tl_lang::Frontend::new(fixtures::no_sql);
    for tail in ["a pick { missing }", "a omit { id, id }", "[...a,...b] pick { text }"] {
        repo.add(
            "graph.tlane",
            format!("external a: {{ id:int text:str }}\nexternal b: {{id:int}}\nlet out = {tail}"),
        );
        let report = tl_lsp::Editor::default()
            .request(&mut compiler, &repo, "graph.tlane", "textDocument/diagnostic", &select_at(0, 0))
            .unwrap();
        assert!(
            report["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|d| d["severity"] == 1 && d["range"]["start"]["line"] == 2),
            "{tail}: {report}"
        );
    }
}

#[test]
fn incomplete_dot_completion_keeps_the_earlier_projected_schema() {
    let mut repo = InMemoryVfs::default();
    let header =
        "let raw = [{id:1,text:\"t\",private:true}]\nlet view = raw omit { private }\nlet copy = view\n";
    for tail in ["let out = copy.", "let out = copy pick { "] {
        repo.add("graph.tlane", format!("{header}{tail}"));
        let response = query(&repo, "completion", select_at(3, tail.len()));
        let labels = response
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["label"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(labels, ["id", "text"], "{tail}");
    }
}

#[test]
fn optional_spread_fields_link_only_to_contributing_declarations() {
    let mut repo = InMemoryVfs::default();
    let line = "let out = [...a, ...b, ...a] pick { text?, id? }";
    let header = "external a: { text:str id:int }\nexternal b: { id:int }\n";
    repo.add("graph.tlane", format!("{header}{line}"));
    let mut editor = tl_lsp::Editor::default();
    let mut frontend = tl_lang::Frontend::new(fixtures::no_sql);
    let mut request = |method, word| {
        let at = select_at(2, line.find(word).unwrap() + 1);
        editor.request(&mut frontend, &repo, "graph.tlane", method, &at).unwrap()
    };
    let links = request("textDocument/definition", "id");
    assert_eq!(links.as_array().unwrap().len(), 2);
    assert_eq!(links[0]["range"]["start"]["line"], 0);
    assert_eq!(links[1]["range"]["start"]["line"], 1);
    let link = request("textDocument/definition", "text");
    assert_eq!(link["range"]["start"], select_at(0, 14)["position"]);
    for name in ["id", "text"] {
        let hover = request("textDocument/hover", name);
        assert!(hover["contents"]["value"].as_str().unwrap().contains("nullable"), "{hover}");
    }
    let hover = request("textDocument/hover", "out");
    let schema = hover["contents"]["value"].as_str().unwrap();
    assert!(schema.contains("id: int?") && schema.contains("text: str?"), "{schema}");
    let partial = "let out = [...a, ...b] pick { id, te? }";
    repo.add("graph.tlane", format!("{header}{partial}"));
    let items = query(&repo, "completion", select_at(2, partial.find('?').unwrap()));
    assert_eq!(items[0]["label"], "text?");
    assert_eq!(items[0]["insertText"], "text");
    let tail = "let more = out pick { ";
    repo.add("graph.tlane", format!("{header}{line}\n{tail}"));
    let completion = query(&repo, "completion", select_at(3, tail.len()));
    let labels =
        completion.as_array().unwrap().iter().map(|item| item["label"].as_str().unwrap()).collect::<Vec<_>>();
    assert_eq!(labels, ["id", "text"]);
}
