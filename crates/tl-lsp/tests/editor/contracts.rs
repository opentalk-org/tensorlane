use crate::{fixtures, fixtures::no_sql};
use serde_json::json;
use tl_core::{Map, Result};
use tl_graph::{Field, Schema, TypeSpec};
use tl_lang::{Frontend, Severity, SqlLogicalValidator};
use tl_lsp::{Editor, capabilities, editor_request};
use tl_source::InMemoryVfs;
#[test]
fn graph_and_editor_use_the_same_checked_sql_schema() -> Result<()> {
    struct Logical;
    impl SqlLogicalValidator for Logical {
        fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
            assert!(query.contains("value + 1.5"));
            assert_eq!(inputs["$in0"][0].ty, TypeSpec::Int);
            Ok(vec![Field::new("x", TypeSpec::Float)])
        }
    }
    let mut v = InMemoryVfs::default();
    v.add("sets#a.tlane", "let a=[1] let b=sql`SELECT value + 1.5 AS x FROM ${a}`");
    let compiled = Frontend::new(Logical).compile(&v)?;
    let table = &compiled.names.tables["sets#a.tlane:b"];
    assert_eq!(table.schema, [Field::new("x", TypeSpec::Float)]);
    assert_eq!(compiled.graph.nodes[&table.row.node].outputs[""], table.schema);

    let hints =
        |names| editor_request(&v, "sets#a.tlane", "textDocument/inlayHint", &serde_json::json!({}), names);
    assert_eq!(hints(None)?, serde_json::json!([]));
    let checked = hints(Some(&compiled.names))?;
    assert!(checked.as_array().unwrap().iter().any(|hint| hint["label"] == ": { x: float }"));
    Ok(())
}
#[test]
fn missing_import_locations_use_the_actual_declaration() -> Result<()> {
    let source =
        "// absent.tlane is missing\r\n/* 🍋 */ import \"absent.tlane\" as a\r\nimport \"absent.tlane\" as b";
    let mut repo = InMemoryVfs::default();
    repo.add("pipeline.tlane", source);
    let mut frontend = Frontend::new(fixtures::no_sql);
    let checked = frontend.check(&repo)?;
    assert!(checked.compilation.is_none());
    let errors: Vec<_> = checked.diagnostics.iter().filter(|d| d.severity == Severity::Error).collect();
    assert_eq!(errors.len(), 2, "each missing import needs its own location");
    let report = tl_lsp::Editor::default().request(
        &mut frontend,
        &repo,
        "pipeline.tlane",
        "textDocument/diagnostic",
        &serde_json::Value::Null,
    )?;
    for (i, error) in errors.iter().enumerate() {
        assert_eq!(error.file, "pipeline.tlane");
        assert!(error.message.contains("absent.tlane"));
        assert_eq!(error.line, i + 2);
        let prefix = &source[..error.offset];
        let line = prefix.rsplit('\n').next().unwrap();
        assert!(line.contains("import"), "diagnostic points before the import path");
        assert_eq!(error.column, line.chars().count() + 1);
        let position = &report["items"][i]["range"]["start"];
        assert_eq!(position["line"], i + 1);
        assert_eq!(position["character"], line.encode_utf16().count());
    }
    Ok(())
}
#[test]
fn lsp_completes_and_hovers_persist_and_contextual_prefixes() -> Result<()> {
    let mut fs = InMemoryVfs::default();
    fs.add("main.tlane", "let x = [1]\ntune x { ");
    let items = editor_request(
        &fs,
        "main.tlane",
        "textDocument/completion",
        &json!({"position": {"line": 1, "character": 9}}),
        None,
    )?;
    let labels: Vec<&str> =
        items.as_array().unwrap().iter().map(|item| item["label"].as_str().unwrap()).collect();
    assert!(labels.contains(&"persist"), "{labels:?}");
    assert!(!labels.contains(&"store"), "{labels:?}");
    assert!(!labels.contains(&"disk_cache"), "{labels:?}");

    fs.add("main.tlane", "store let store = [1]\ndisk let disk = [2]\ntune store { persist = \"disk\" }\n");
    let mut editor = Editor::default();
    let mut frontend = Frontend::new(no_sql);
    let hover = |editor: &mut Editor, frontend: &mut Frontend<_>, line, col| {
        editor
            .request(
                frontend,
                &fs,
                "main.tlane",
                "textDocument/hover",
                &json!({"position": {"line": line, "character": col}}),
            )
            .unwrap()
    };
    assert!(
        hover(&mut editor, &mut frontend, 2, 14)["contents"]["value"]
            .as_str()
            .unwrap()
            .contains("persistence tier")
    );
    assert!(
        hover(&mut editor, &mut frontend, 0, 2)["contents"]["value"]
            .as_str()
            .unwrap()
            .contains("durable object storage")
    );
    assert!(
        hover(&mut editor, &mut frontend, 1, 2)["contents"]["value"]
            .as_str()
            .unwrap()
            .contains("local disk cache")
    );
    assert!(
        hover(&mut editor, &mut frontend, 0, 11)["contents"]["value"].as_str().unwrap().contains("table")
    );

    // Semantic tokens distinguish contextual `store`/`disk` prefix keywords from binding names.
    let tokens = editor
        .request(&mut frontend, &fs, "main.tlane", "textDocument/semanticTokens/full", &json!({}))
        .unwrap();
    let legend = &capabilities()["semanticTokensProvider"]["legend"]["tokenTypes"];
    let mut line_tokens = Vec::new();
    let (mut line, mut col) = (0usize, 0usize);
    for chunk in tokens["data"].as_array().unwrap().as_chunks::<5>().0 {
        let dl = chunk[0].as_u64().unwrap() as usize;
        let dc = chunk[1].as_u64().unwrap() as usize;
        line += dl;
        col = if dl > 0 { dc } else { col + dc };
        let role = legend[chunk[3].as_u64().unwrap() as usize].as_str().unwrap();
        line_tokens.push((line, col, role));
    }
    assert_eq!(line_tokens[0], (0, 0, "keyword"));
    assert_eq!(line_tokens[1], (0, 6, "storageKeyword"));
    assert_eq!(line_tokens[2], (0, 10, "constantTable"));
    let line1: Vec<_> = line_tokens.iter().copied().filter(|(l, _, _)| *l == 1).collect();
    assert_eq!(line1[0], (1, 0, "keyword"));
    assert_eq!(line1[1], (1, 5, "storageKeyword"));
    assert_eq!(line1[2], (1, 9, "constantTable"));
    Ok(())
}
