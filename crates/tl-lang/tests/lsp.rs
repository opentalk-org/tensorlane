use serde_json::{Value, json};
use tl_core::Map;
use tl_lang::{capabilities, editor_request as request};
use tl_source::{InMemoryVfs, Vfs};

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
let visible = sql`SELECT 'ß', id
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
