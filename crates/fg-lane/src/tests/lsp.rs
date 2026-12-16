use crate::lsp::{LspServer, read_message, write_message};
use serde_json::{Value, json};
use std::io::Cursor;
use tempfile::tempdir;

fn frame(msg: &Value) -> Vec<u8> {
    let mut buf = Vec::new();
    write_message(&mut buf, msg).unwrap();
    buf
}

fn open_msg(uri: &str, text: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "textDocument/didOpen",
        "params": {
            "textDocument": { "uri": uri, "languageId": "tlane", "version": 1, "text": text }
        }
    })
}

fn decode_sem_tokens(data: &[Value]) -> Vec<(u32, u32, u32, u32, u32)> {
    let nums: Vec<u32> = data.iter().map(|v| v.as_u64().unwrap() as u32).collect();
    let (mut line, mut col, mut out) = (0u32, 0u32, Vec::new());
    for chunk in nums.as_chunks::<5>().0 {
        line += chunk[0];
        col = if chunk[0] == 0 { col + chunk[1] } else { chunk[1] };
        out.push((line, col, chunk[2], chunk[3], chunk[4]));
    }
    out
}

#[test]
fn initialize_and_stdio_framing_roundtrip() {
    let mut input = Vec::new();
    input.extend(frame(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })));
    input.extend(frame(&json!({ "jsonrpc": "2.0", "method": "initialized", "params": {} })));
    input.extend(frame(&json!({ "jsonrpc": "2.0", "id": 2, "method": "shutdown", "params": null })));
    input.extend(frame(&json!({ "jsonrpc": "2.0", "method": "exit", "params": null })));

    let mut out = Vec::new();
    LspServer::default().serve(Cursor::new(input), &mut out).unwrap();

    let mut reader = Cursor::new(out);
    let init_resp = read_message(&mut reader).unwrap().unwrap();
    let caps = &init_resp["result"]["capabilities"];
    assert_eq!(caps["textDocumentSync"], 1);
    assert_eq!(caps["hoverProvider"], true);
    assert_eq!(caps["definitionProvider"], true);
    assert_eq!(caps["inlayHintProvider"], true);
    assert_eq!(caps["codeActionProvider"], true);
    assert_eq!(caps["documentFormattingProvider"], true);
    assert_eq!(caps["completionProvider"]["triggerCharacters"], json!([".", "("]));
    assert_eq!(
        caps["semanticTokensProvider"]["legend"]["tokenTypes"],
        json!([
            "function",
            "class",
            "property",
            "variable",
            "type",
            "operator",
            "keyword",
            "parameter",
            "namespace"
        ])
    );

    let shut_resp = read_message(&mut reader).unwrap().unwrap();
    assert_eq!(shut_resp["id"], 2);
    assert_eq!(shut_resp["result"], Value::Null);
    assert!(read_message(&mut reader).unwrap().is_none());
}

#[test]
fn did_open_catches_untyped_dict_and_code_action_fixes_it() {
    let mut srv = LspServer::default();
    let uri = "file:///tmp/test_dict.tlane";
    let src = "let docs $= {\n    id: str\n    meta: dict\n}\n";

    let msgs = srv.handle_message(&open_msg(uri, src));
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["method"], "textDocument/publishDiagnostics");
    let diags = msgs[0]["params"]["diagnostics"].as_array().unwrap();
    assert_eq!(diags.len(), 1);
    assert!(diags[0]["message"].as_str().unwrap().contains("untyped 'dict'"));

    let ca_resp = srv.handle_message(&json!({
        "jsonrpc": "2.0",
        "id": 10,
        "method": "textDocument/codeAction",
        "params": {
            "textDocument": { "uri": uri },
            "range": diags[0]["range"],
            "context": { "diagnostics": diags }
        }
    }));
    let actions = ca_resp[0]["result"].as_array().unwrap();
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0]["title"], "Replace 'dict' with 'json'");
    let edit = &actions[0]["edit"]["changes"][uri][0];
    assert_eq!(edit["newText"], "json");
    assert_eq!(edit["range"]["start"]["line"], 2);
    assert_eq!(edit["range"]["start"]["character"], 10);
    assert_eq!(edit["range"]["end"]["character"], 14);
}

#[test]
fn semantic_tokens_cover_ast_roles() {
    let mut srv = LspServer::default();
    let uri = "file:///tmp/sem.tlane";
    let src = "\
import ./helpers as helpers
from python(\"./ops.py\") import score
fn helper(x) { return x }
let threshold = 0.5
let docs $= {
    id: str
    val ~= score(text = docs.id)
}
";
    srv.handle_message(&open_msg(uri, src));
    let resp = srv.handle_message(&json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "textDocument/semanticTokens/full",
        "params": { "textDocument": { "uri": uri } }
    }));
    let decoded = decode_sem_tokens(resp[0]["result"]["data"].as_array().unwrap());
    let has = |kind: u32, mods: u32| decoded.iter().any(|t| t.3 == kind && t.4 == mods);
    assert!(has(8, 1), "module alias should be namespace|declaration");
    assert!(has(0, 1), "imported op / fn should be function|declaration");
    assert!(has(3, 3), "let value should be variable|declaration|readonly");
    assert!(has(1, 1), "table should be class|declaration");
    assert!(has(2, 1), "column should be property|declaration");
    assert!(has(4, 0), "type annotation should be type");
    assert!(has(7, 0), "kwarg should be parameter");
    assert!(has(6, 0), "sigil ($=, ~=) should be keyword");
}

#[test]
fn inlay_hints_completions_and_stream_code_action_with_python_ops() {
    let dir = tempdir().unwrap();
    let py_path = dir.path().join("ops.py");
    std::fs::write(
        &py_path,
        "\
from dataclasses import dataclass
from typing import Iterator

@dataclass
class RiskSummary:
    score: float
    reason: str

def assess(text: str) -> RiskSummary:
    return RiskSummary(0.1, text)

def compute_score(_x: str) -> float:
    return 1.0

def aggregate(_items: Iterator[str]) -> float:
    return 0.0
",
    )
    .unwrap();

    let lane_path = dir.path().join("main.tlane");
    let uri = format!("file://{}", lane_path.display());
    let src = "\
from python(\"./ops.py\") import RiskSummary, assess, compute_score, aggregate

type RiskSummary {
    score: float
    reason: str
}

let docs $= {
    id: str
    risk ~= assess(docs.id)
    val ~= compute_score(docs.id)
}

let total = aggregate(docs.id)
";
    let mut srv = LspServer::default();
    let open_out = srv.handle_message(&open_msg(&uri, src));
    let diags = open_out[0]["params"]["diagnostics"].as_array().unwrap();
    let errors: Vec<_> = diags.iter().filter(|d| d["severity"] == 1).collect();
    assert_eq!(errors.len(), 1, "diags: {diags:?}");
    assert!(errors[0]["message"].as_str().unwrap().contains("stream(...)"));

    // Inlay hints: risk: RiskSummary, val: float, total: float
    let hints_resp = srv.handle_message(&json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "textDocument/inlayHint",
        "params": { "textDocument": { "uri": uri } }
    }));
    let labels: Vec<&str> =
        hints_resp[0]["result"].as_array().unwrap().iter().map(|h| h["label"].as_str().unwrap()).collect();
    assert!(labels.contains(&": RiskSummary"), "hints: {labels:?}");
    assert!(labels.contains(&": float"), "hints: {labels:?}");

    // Code action: Wrap argument in stream(...)
    let ca_resp = srv.handle_message(&json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "textDocument/codeAction",
        "params": {
            "textDocument": { "uri": uri },
            "range": diags[0]["range"],
            "context": { "diagnostics": diags }
        }
    }));
    let actions = ca_resp[0]["result"].as_array().unwrap();
    assert_eq!(actions[0]["title"], "Wrap argument in stream(...)");
    assert_eq!(actions[0]["edit"]["changes"][&uri][0]["newText"], "stream(docs.id)");

    // Completion: `docs.` columns + `docs.risk.` dataclass fields + `tune(` options
    let comp_src = format!("{src}\nlet _a = docs.\nlet _b = docs.risk.\ntune(docs, )\n");
    srv.handle_message(&open_msg(&uri, &comp_src));
    let lines: Vec<&str> = comp_src.lines().collect();
    let l_docs = lines.iter().position(|l| *l == "let _a = docs.").unwrap() as u32;
    let l_risk = lines.iter().position(|l| *l == "let _b = docs.risk.").unwrap() as u32;
    let l_tune = lines.iter().position(|l| *l == "tune(docs, )").unwrap() as u32;

    let c1 = srv.handle_message(&json!({
        "jsonrpc": "2.0", "id": 5, "method": "textDocument/completion",
        "params": { "textDocument": { "uri": uri }, "position": { "line": l_docs, "character": 14 } }
    }));
    let labels1: Vec<&str> =
        c1[0]["result"].as_array().unwrap().iter().map(|i| i["label"].as_str().unwrap()).collect();
    assert!(labels1.contains(&"id") && labels1.contains(&"risk") && labels1.contains(&"val"));

    let c2 = srv.handle_message(&json!({
        "jsonrpc": "2.0", "id": 6, "method": "textDocument/completion",
        "params": { "textDocument": { "uri": uri }, "position": { "line": l_risk, "character": 19 } }
    }));
    let labels2: Vec<&str> =
        c2[0]["result"].as_array().unwrap().iter().map(|i| i["label"].as_str().unwrap()).collect();
    assert!(labels2.contains(&"score") && labels2.contains(&"reason"), "got: {labels2:?}");

    let c3 = srv.handle_message(&json!({
        "jsonrpc": "2.0", "id": 7, "method": "textDocument/completion",
        "params": { "textDocument": { "uri": uri }, "position": { "line": l_tune, "character": 11 } }
    }));
    let labels3: Vec<&str> =
        c3[0]["result"].as_array().unwrap().iter().map(|i| i["label"].as_str().unwrap()).collect();
    assert!(labels3.contains(&"batch") && labels3.contains(&"concurrency"), "got: {labels3:?}");
}

#[test]
fn option_completion_follows_the_clause_keyword_not_its_target() {
    let mut srv = LspServer::default();
    let uri = "file:///tmp/opts.trun";
    let src = "tune embed()\ntune [a, b]()\nworker gpu()\nrun prep(cleaned, )\nstorage clips.mos()\n\
               let s = stream(docs, )\nrun fix(x, refresh = pick(a, ))\n";
    srv.handle_message(&open_msg(uri, src));
    let labels_at = |srv: &mut LspServer, line: u32, character: u32| -> Vec<String> {
        let resp = srv.handle_message(&json!({
            "jsonrpc": "2.0", "id": 20, "method": "textDocument/completion",
            "params": { "textDocument": { "uri": uri }, "position": { "line": line, "character": character } }
        }));
        let items = resp[0]["result"].as_array().unwrap();
        items
            .iter()
            .filter(|i| i["detail"] == "option")
            .map(|i| i["label"].as_str().unwrap().to_owned())
            .collect()
    };
    assert!(labels_at(&mut srv, 0, 11).contains(&"batch".to_owned()), "tune embed(");
    assert!(labels_at(&mut srv, 1, 12).contains(&"concurrency".to_owned()), "tune [a, b](");
    assert!(labels_at(&mut srv, 2, 11).contains(&"vram".to_owned()), "worker gpu(");
    let run = labels_at(&mut srv, 3, 18);
    assert!(run.contains(&"description".to_owned()) && !run.contains(&"scratch".to_owned()), "run: {run:?}");
    let storage = labels_at(&mut srv, 4, 18);
    assert!(storage.contains(&"disk".to_owned()) && storage.contains(&"fallback".to_owned()), "{storage:?}");
    assert_eq!(labels_at(&mut srv, 5, 21), vec!["by".to_owned()], "stream(");
    assert!(labels_at(&mut srv, 6, 29).is_empty(), "a call nested in a run clause gets no run options");
}

#[test]
fn formatting_indents_and_trims_whitespace() {
    let mut srv = LspServer::default();
    let uri = "file:///tmp/fmt.tlane";
    let messy = "let docs $= {   \n  id: str  \n  val ~= f(docs.id)\n  }\n";
    srv.handle_message(&open_msg(uri, messy));
    let resp = srv.handle_message(&json!({
        "jsonrpc": "2.0", "id": 8, "method": "textDocument/formatting",
        "params": { "textDocument": { "uri": uri }, "options": { "tabSize": 4, "insertSpaces": true } }
    }));
    let formatted = resp[0]["result"][0]["newText"].as_str().unwrap();
    assert_eq!(formatted, "let docs $= {\n    id: str\n    val ~= f(docs.id)\n}\n");
}

#[test]
fn definition_resolves_actual_python_symbol_line_and_col() {
    let dir = tempdir().unwrap();
    let py_path = dir.path().join("ops.py");
    std::fs::write(
        &py_path,
        "# header comment\n\ndef first(x: str) -> str:\n    return x\n\ndef target_op(x: str) -> str:\n    return x.upper()\n",
    )
    .unwrap();
    let lane_path = dir.path().join("main.tlane");
    let src = "from python(\"./ops.py\") import target_op\nlet docs $= {\n  id: str\n  y $= target_op(docs.id)\n}\n";
    std::fs::write(&lane_path, src).unwrap();
    let uri = format!("file://{}", lane_path.display());

    let mut srv = LspServer::default();
    srv.handle_message(&open_msg(&uri, src));
    let def_resp = srv.handle_message(&json!({
        "jsonrpc": "2.0", "id": 9, "method": "textDocument/definition",
        "params": { "textDocument": { "uri": uri }, "position": { "line": 3, "character": 8 } }
    }));
    let res = &def_resp[0]["result"];
    assert_eq!(res["uri"].as_str().unwrap(), format!("file://{}", py_path.display()));
    assert_eq!(res["range"]["start"]["line"], 5);
    assert_eq!(res["range"]["start"]["character"], 4);
}
