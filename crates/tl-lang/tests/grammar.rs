mod fixtures;

use tl_core::Result;
use tl_graph::{Compilation, InputSpec, OpKind};
use tl_lang::{Frontend, Severity, format};
use tl_source::InMemoryVfs;

fn project(source: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add("pipeline.tlane", source);
    repo
}

fn compile(source: &str) -> Result<Compilation> {
    Frontend::new(fixtures::no_sql).compile(&project(source))
}

#[test]
fn secret_takes_one_positional_quoted_name() -> Result<()> {
    for source in [
        r#"let token=secret(bogus="X")"#,
        r#"let token=secret(("X"))"#,
        r#"let token=secret("X","Y")"#,
        "let token=secret(name)",
        "let token=secret(1)",
    ] {
        assert!(compile(source).is_err(), "compiled invalid secret expression {source}");
        assert!(format(source).is_err(), "formatted invalid secret expression {source}");
    }
    let valid = format(r#"let token=secret(/* name */ "TOKEN",)"#)?;
    compile(&valid)?;
    assert_eq!(format(&valid)?, valid);
    Ok(())
}

#[test]
fn unary_not_requires_a_boolean_operand() -> Result<()> {
    let compiled = compile("let result=[!true, !false, !!true, !(3 < 4), !false && false]")?;
    let id = &compiled.names.tables["pipeline.tlane:result"].row.node;
    let OpKind::Input(InputSpec::Inline(rows)) = &compiled.graph.nodes[id].kind else {
        panic!("constant boolean expressions should produce inline rows")
    };
    let values: Vec<_> = rows.iter().map(|row| row[0].as_str()).collect();
    assert_eq!(values, ["false", "true", "true", "false", "false"]);
    for operand in ["1", r#""false""#, "none", "[true]", "(1+2)"] {
        let source = format!("let out=!{operand}");
        let error = compile(&source).expect_err(&source);
        assert!(error.to_string().contains("out"), "{error}");
    }
    Ok(())
}

#[test]
fn integer_separators_cannot_turn_an_identifier_into_a_loop_bound() -> Result<()> {
    for count in ["_1", "__2__", "0", "4_294_967_296"] {
        let source = format!("let rows=loop(max_iters={count}) {{ let first=[5] }}");
        assert!(format(&source).is_err(), "invalid iteration count accepted: {count}");
        assert!(compile(&source).is_err(), "{source}");
    }
    let source = format("let rows=loop(max_iters=4_294_967_295,) { let first=[5] }")?;
    let checked = compile(&source)?;
    let id = &checked.names.tables["pipeline.tlane:rows"].row.node;
    assert!(matches!(checked.graph.nodes[id].kind, OpKind::Loop { max_iters: Some(u32::MAX), .. }));
    Ok(())
}

#[test]
fn tensor_dimensions_require_positive_u64_integer_tokens() -> Result<()> {
    for size in ["_1", "_2_", "0", "18_446_744_073_709_551_616"] {
        let source = format!("external rows: {{ image: tensor[f32, 2, {size}] }}");
        assert!(format(&source).is_err(), "invalid tensor dimension accepted: {size}");
        assert!(compile(&source).is_err(), "{source}");
    }
    let source = format("external rows: { image: tensor[f32, 18_446_744_073_709_551_615] }")?;
    compile(&source)?;
    Ok(())
}

#[test]
fn missing_import_locations_use_the_actual_declaration() -> Result<()> {
    let source =
        "// absent.tlane is missing\r\n/* 🍋 */ import \"absent.tlane\" as a\r\nimport \"absent.tlane\" as b";
    let repo = project(source);
    let mut frontend = Frontend::new(fixtures::no_sql);
    let checked = frontend.check(&repo)?;
    assert!(checked.compilation.is_none());
    let errors: Vec<_> = checked.diagnostics.iter().filter(|d| d.severity == Severity::Error).collect();
    assert_eq!(errors.len(), 2, "each missing import needs its own location");
    let report = frontend.editor_request(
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
fn qualified_records_bind_leaf_arguments_and_alternative_ports_without_flattening() -> Result<()> {
    for (path, code) in [
        (
            "ops/route.py",
            "from ._types import A, B, Event\ndef route(row: A) -> Event:\n    return B(row.x) if row.x < 0 else row",
        ),
        (
            "ops/src/lib.rs",
            "mod types; use types::{A, B, Event};
             pub fn route(row: A) -> Event {
               if row.x < 0 { Event::B(B { y: row.x }) } else { Event::A(row) }
             }",
        ),
    ] {
        let source = format!(
            r#"import "schema.tlane" as s
               from "{path}" import route
               external rows:s.A
               let (right:s.B, left:s.A)=route(rows)"#
        );
        let mut repo = project(&source);
        repo.add("schema.tlane", "type A { x:int } type B { y:int } type Event=A|B");
        repo.add(path, code);
        for (path, content) in tl_lang::generate(&repo)? {
            repo.add(&path, content);
        }
        let mut frontend = Frontend::new(fixtures::no_sql);
        let c = frontend.compile(&repo)?;
        let left = &c.names.tables["pipeline.tlane:left"];
        let right = &c.names.tables["pipeline.tlane:right"];
        assert_eq!(left.row.node, right.row.node);
        assert_eq!(left.row.port.as_deref(), Some("A"));
        assert_eq!(right.row.port.as_deref(), Some("B"));
        assert_eq!(left.schema[0].name, "x");
        assert_eq!(right.schema[0].name, "y");
        repo.add("pipeline.tlane", source.replace("left:s.A", "left:A"));
        assert!(frontend.compile(&repo).is_err(), "alias must not re-export bare A");
    }
    Ok(())
}

#[test]
fn side_inputs_accept_only_a_qualified_reference() -> Result<()> {
    for (mode, ty, body) in [("broadcast", "list[int]", "sum(ys)"), ("latest", "int", "ys")] {
        let mut repo = project("let rows=[1,2]");
        repo.add("ops.py", format!("def consume(x:int, ys:{ty}) -> int: return x+{body}"));
        let mut frontend = Frontend::new(fixtures::no_sql);
        let source = |argument: &str| {
            format!("from \"ops.py\" import consume let rows=[1,2] let out=consume(rows,{mode}({argument}))")
        };
        for reference in ["rows", "rows.value,", "rows /* qualified */ .value"] {
            repo.add("pipeline.tlane", format(&source(reference))?);
            frontend.compile(&repo)?;
        }
        for argument in ["(rows)", "(rows.value)", "rows.*", "x=rows", "rows,rows"] {
            let invalid = source(argument);
            repo.add("pipeline.tlane", invalid.clone());
            assert!(frontend.compile(&repo).is_err(), "compiled {invalid}");
            assert!(format(&invalid).is_err(), "formatted {invalid}");
        }
    }
    Ok(())
}

#[test]
fn only_identifiers_can_qualify_record_types() -> Result<()> {
    for source in ["external data:s.Event", "let (ok:s.Event, other:s.Other)=route(rows)"] {
        let valid = format(source)?;
        assert_eq!(format(&valid)?, valid);
        for bogus in ["s.*", "s.*.Event"] {
            let invalid = source.replace("s.Event", bogus);
            assert!(format(&invalid).is_err(), "formatted {invalid}");
        }
    }
    Ok(())
}

fn operation_location(file: &str, name: &str, code: &str) -> Result<()> {
    let source = format!(r#"from "{file}" import {name}"#);
    let mut repo = project(&source);
    repo.add(file, code);
    let checked = Frontend::new(fixtures::no_sql).check(&repo)?;
    assert!(checked.compilation.is_none());
    let errors: Vec<_> = checked.diagnostics.iter().filter(|d| d.severity == Severity::Error).collect();
    let [error] = errors.as_slice() else { panic!("{errors:?}") };
    assert_eq!(error.code, "operation");
    assert_eq!(error.file, file);
    let declaration = code.rfind('\n').unwrap() + 1;
    assert_eq!(error.line, 3, "diagnostic matched a comment or name prefix: {error:?}");
    assert!((declaration..code.len()).contains(&error.offset));
    assert_eq!(error.column, code[declaration..error.offset].chars().count() + 1);
    Ok(())
}

#[test]
fn python_operation_errors_point_to_the_definition() -> Result<()> {
    operation_location(
        "op.py",
        "cost",
        "# 🍋 def cost\r\ndef costs(x:int)->int: return x\r\nasync def cost(x): return x",
    )
}

#[test]
fn rust_operation_errors_point_to_the_definition() -> Result<()> {
    for prefix in [
        "// fn match",
        "/* fn r#match() */",
        r##"const TEXT:&str = r#"pub fn r#match()"#;"##,
        "mod other { pub fn r#match() -> i64 { 1 } }",
        "macro_rules! example { () => { fn r#match() {} } }",
    ] {
        let code = format!("{prefix}\npub fn matches()->i64 {{ 2 }}\npub fn r#match() {{}}");
        operation_location("src/lib.rs", "match", &code)?;
    }
    operation_location("src/lib.rs", "match", "// LF\n// raw\npub fn /* name */ r#match() {}")
}

#[test]
fn inline_lists_preserve_flat_records_and_nullable_elements() -> Result<()> {
    let source = |cell: &str| {
        format!(
            "type Child {{ n:int }} type Rows {{ cells:list[Child?]? }}
         let t:Rows=[{{cells:{cell}}},{{cells:[]}},{{cells:none}}]"
        )
    };
    let mut repo = project(&source("[{n:2},none,{n:1},{n:2}]"));
    for (path, text) in tl_lang::generate(&repo)? {
        repo.add(&path, text);
    }
    let mut frontend = Frontend::new(fixtures::no_sql);
    let c = frontend.compile(&repo)?;
    let id = &c.names.tables["pipeline.tlane:t"].row.node;
    let OpKind::Input(InputSpec::Inline(rows)) = &c.graph.nodes[id].kind else { panic!() };
    assert_eq!(rows.as_slice(), [[r#"[{"n":2},null,{"n":1},{"n":2}]"#], ["[]"], ["null"]].as_slice());
    for invalid in ["[1]", "[{}]", "[{n:true}]", "[{n:1,extra:2}]", "[[{n:1}]]"] {
        repo.add("pipeline.tlane", source(invalid));
        assert!(frontend.compile(&repo).is_err(), "accepted invalid list {invalid}");
    }
    Ok(())
}

#[test]
fn empty_or_null_lists_must_resolve_their_element_type() {
    for source in ["let t:list[Missing]=[]", "let t:list[Missing]=[[]]", "let t:list[Missing?]?=[none]"] {
        assert!(compile(source).is_err(), "accepted unresolvable annotation {source}");
    }
}

#[test]
fn acyclic_forward_columns_preserve_all_value_edges() -> Result<()> {
    const COUNT: usize = 256;
    let mut source = String::from("from \"ops.py\" import double let r=[1,2] extend {\n");
    for i in 0..COUNT - 1 {
        source.push_str(&format!("c{i}=double(r.c{})\n", i + 1));
    }
    source.push_str(&format!("c{}=double(r.value)\n}}", COUNT - 1));
    let mut repo = project(&source);
    repo.add("ops.py", "def double(x:int)->int: return 2*x");
    let mut frontend = Frontend::new(fixtures::no_sql);
    let c = frontend.compile(&repo)?;
    let table = &c.names.tables["pipeline.tlane:r"];
    assert_eq!(table.columns.len(), COUNT + 1);
    let mut previous = &table.columns["value"];
    for i in (0..COUNT).rev() {
        let field = &table.columns[&format!("c{i}")];
        let op = &c.graph.nodes[&field.node];
        assert_eq!(op.inputs["pos:0"], *previous, "c{i}");
        assert_eq!(op.inputs["row"], table.row);
        previous = field;
    }
    repo.add("pipeline.tlane", source.replace("r.value", "r.c0"));
    let error = frontend.compile(&repo).unwrap_err();
    assert!(error.to_string().contains("cycle"), "{error}");
    Ok(())
}

#[test]
fn local_bindings_shadow_an_entire_imported_namespace() -> Result<()> {
    for body in [
        "fn apply(group) { return double(group.value) }",
        "fn apply(t) { let group=t return double(group.value) }",
    ] {
        let mut repo = project(&format!(
            r#"import "other.tlane" as group
               from "ops.py" import double
               let data=[1,2]
               let captured=double(group.value)
               {body}
               let out=apply(data)"#
        ));
        repo.add("other.tlane", "let value=[20,30]");
        repo.add("ops.py", "def double(x:int)->int: return 2*x");
        let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
        for (binding, owner) in [("captured", "other.tlane:value"), ("out", "pipeline.tlane:data")] {
            let input = &c.names.tables[owner];
            let output = &c.names.tables[&format!("pipeline.tlane:{binding}")];
            let node = &c.graph.nodes[&output.row.node];
            assert_eq!(node.inputs["pos:0"], input.columns["value"], "{binding} in {body}");
            assert_eq!(node.inputs["row"], input.row);
        }
    }
    Ok(())
}

#[test]
fn long_call_chains_and_cycles_have_distinct_outcomes() -> Result<()> {
    const COUNT: usize = 256;
    let mut source = String::from("from \"ops.py\" import double\n");
    for i in 0..COUNT {
        source.push_str(&format!("let d{i}=double(d{})\n", i + 1));
    }
    let mut repo = project(&format!("{source} let d{COUNT}=[2,3]"));
    repo.add("ops.py", "def double(x:int)->int: return 2*x");
    let mut frontend = Frontend::new(fixtures::no_sql);
    let c = frontend.compile(&repo)?;
    assert_eq!(c.graph.nodes.len(), COUNT + 1);
    for i in 0..COUNT {
        let id = &c.names.tables[&format!("pipeline.tlane:d{i}")].row.node;
        let parent = &c.names.tables[&format!("pipeline.tlane:d{}", i + 1)];
        assert_eq!(c.graph.nodes[id].inputs["pos:0"], parent.columns["value"]);
    }
    repo.add("pipeline.tlane", format!("{source} let d{COUNT}=double(d0)"));
    let error = frontend.compile(&repo).unwrap_err();
    assert!(error.to_string().contains("cycle"), "{error}");
    Ok(())
}

#[test]
fn forward_columns_across_tables_distinguish_base_fields_from_cycles() -> Result<()> {
    // All tables extend the same rows. The last column needs the first
    // table's base value, so the apparent cycle disappears at field level.
    const COUNT: usize = 256;
    let mut source = String::from("from \"ops.py\" import double let root=[1,2]\n");
    for i in 0..COUNT - 1 {
        source.push_str(&format!("let t{i}=root extend {{ k=double(t{}.k) }}\n", i + 1));
    }
    source.push_str(&format!("let t{}=root extend {{ k=double(t0.value) }}", COUNT - 1));
    let mut repo = project(&source);
    repo.add("ops.py", "def double(x:int)->int: return 2*x");
    let mut frontend = Frontend::new(fixtures::no_sql);
    let c = frontend.compile(&repo)?;
    let root = &c.names.tables["pipeline.tlane:root"];
    let mut previous = &root.columns["value"];
    for i in (0..COUNT).rev() {
        let table = &c.names.tables[&format!("pipeline.tlane:t{i}")];
        assert_eq!(table.row, root.row);
        let field = &table.columns["k"];
        let op = &c.graph.nodes[&field.node];
        assert_eq!(op.inputs["pos:0"], *previous, "t{i}.k");
        previous = field;
    }
    repo.add("pipeline.tlane", source.replace("t0.value", "t0.k"));
    let error = frontend.compile(&repo).unwrap_err();
    assert!(error.to_string().contains("cycle"), "{error}");
    Ok(())
}

#[test]
fn editor_rejections_also_fail_in_the_language_parser() {
    let source = include_str!("../../../editors/tree-sitter-tlane/test/invalid.json");
    let cases: Vec<String> = serde_json::from_str(source).unwrap();
    assert!(cases.len() >= 42);
    let accepted: Vec<_> = cases.iter().filter(|s| format(s).is_ok()).collect();
    assert!(accepted.is_empty(), "invalid examples formatted successfully: {accepted:?}");
}
