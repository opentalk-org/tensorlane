use crate::fixtures;
use fixtures::no_sql;
use tl_lang::{Frontend, Severity};
use tl_source::InMemoryVfs;

fn input(src: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", src);
    repo
}

#[test]
fn check_loop_stop_types_and_static_row_counts() {
    let mut compiler = Frontend::new(no_sql);
    for expr in [
        "loop {let items=[1]}",
        "loop until 1 {let items=[1]}",
        "loop until items.value {let items=[true,false]}",
        "loop until items.value {let items:bool=[]}",
        "loop until items.value {let items:bool?=[none]}",
        "loop until items.value && true {let items=[1]}",
        "loop until items.value > true {let items=[1]}",
    ] {
        let v = input(&format!("let test={expr}"));
        assert!(compiler.compile(&v).is_err(), "{expr}");
        assert!(compiler.check(&v).unwrap().compilation.is_none(), "{expr}");
    }
    for expr in [
        "loop(max_iters=3) {let items=[1]}",
        "loop until items.value {let items=[true]}",
        "loop until items.value * 2 > 4 && true {let items=[1]}",
        "loop until items.value {let items:bool=jsonl(\"input.jsonl\")}",
    ] {
        let v = input(&format!("let test={expr}"));
        compiler.compile(&v).unwrap();
    }
}

#[test]
fn preset_checks_compiled_names_and_dotted_columns() {
    let mut v = input("let q=[1]");
    v.add("a.tlane", "import \"main.tlane\" as m");
    let mut compiler = Frontend::new(no_sql);
    v.add("tl.toml", "[run.quick]\ntargets=['a.tlane:m.q.value','main.tlane:q']");
    compiler.compile(&v).unwrap();
    v.add("tl.toml", "[run.quick]\ntargets=['a.tlane:m.q.bad','main.tlane:nope','missing.tlane:q']");
    assert!(compiler.compile(&v).is_err());
    let report = compiler.check(&v).unwrap();
    assert_eq!(report.diagnostics.len(), 3);
    assert!(report.diagnostics.iter().all(|d| d.file == "tl.toml" && d.code == "unknown-target"));
}

#[test]
fn collect_errors_and_project_utf16_positions() {
    let mut v = input("/* 🍋 */ let a=missing\nlet b=absent");
    v.add("other.tlane", "let c=nope");
    let mut compiler = Frontend::new(no_sql);
    let result = compiler.check(&v).unwrap();
    assert!(result.compilation.is_none());
    assert_eq!(result.diagnostics.len(), 3);
    let request = tl_lsp::Editor::default()
        .request(&mut compiler, &v, "main.tlane", "textDocument/diagnostic", &serde_json::Value::Null)
        .unwrap();
    assert_eq!(request["items"].as_array().unwrap().len(), 2);
    assert_eq!(request["items"][0]["range"]["start"]["character"], 13);
    assert_eq!(request["items"][1]["range"]["start"]["line"], 1);
    v.add("main.tlane", "let a =");
    v.add("other.tlane", "let b =");
    assert_eq!(compiler.check(&v).unwrap().diagnostics.len(), 2);
}

#[test]
fn comprehension_inputs_and_filters_contribute_to_the_operation_hash() {
    let mut repo =
        input("from \"ops.py\" import tokens\nlet docs=[\"a b\",\"c\"] let out=tokens(docs,@batch<=10)");
    let mut compiler = Frontend::new(no_sql);
    let mut compile = |limit, step| {
        repo.add(
            "ops.py",
            format!(
                r#"
def take(texts):
    return texts[::{step}]
def valid(word):
    return len(word) > {limit}
def tokens(texts: list[str]) -> list[list[str]]:
    return [[word for word in text.split() if valid(word)] for text in take(texts)]
"#
            ),
        );
        let report = compiler.check(&repo).unwrap();
        assert!(report.diagnostics.is_empty(), "{:?}", report.diagnostics);
        report.compilation.unwrap().names.tables["main.tlane:out"].row.node.clone()
    };
    let original = compile(0, 1);
    assert_ne!(original, compile(1, 1));
    assert_ne!(original, compile(0, 2));
}

#[test]
fn warnings_leave_graph_and_independent_targets_unchanged() {
    let mut v = input(
        r#"from "ops.py" import f, unused
        external rows: {id:int sample:bytes}
        let result=f(rows.id group all)
        temp let dead=[1]
        let independent=[2]"#,
    );
    v.add(
        "ops.py",
        r#"from functools import lru_cache
import math
state = []
@lru_cache
def f(values:list[int])->int:
    return len(state)
def unused()->int:
    return 1
"#,
    );
    let mut frontend = Frontend::new(no_sql);
    let plain = frontend.compile(&v).unwrap();
    let report = frontend.check(&v).unwrap();
    assert_eq!(
        serde_json::to_value(&plain.graph).unwrap(),
        serde_json::to_value(&report.compilation.unwrap().graph).unwrap()
    );
    for code in
        ["unused-import", "unused-parameter", "unused-temp", "global-list", "worker-cache", "mutable-global"]
    {
        assert!(report.diagnostics.iter().any(|d| d.code == code), "{code} {:?}", report.diagnostics);
    }
    assert!(
        report
            .diagnostics
            .iter()
            .all(|d| d.severity == Severity::Warning && !d.message.contains("independent"))
    );
}

#[test]
fn separate_source_and_import_errors_have_locations() {
    let mut v = input("import \"x.tlane\" as x\nimport \"y.tlane\" as y");
    let mut compiler = Frontend::new(no_sql);
    let result = compiler.check(&v).unwrap();
    assert_eq!(result.diagnostics.len(), 2);
    assert_eq!(result.diagnostics[1].line, 2);
    v.add("main.tlane", "from \"entry.py\" import a,b");
    v.add("entry.py", "def a(x): return x\ndef b(y): return y");
    let result = compiler.check(&v).unwrap();
    assert_eq!(result.diagnostics.len(), 2);
    assert_eq!(result.diagnostics[1].file, "entry.py");
    assert_eq!(result.diagnostics[1].line, 2);
}

#[test]
fn rust_unused_parameter_is_advisory() {
    let mut v = input("from \"entry.rs\" import f\nlet a=[1] let b=f(a.value)");
    v.add("entry.rs", "pub fn f(arg:i64)->i64 { 2 }");
    let checked = Frontend::new(no_sql).check(&v).unwrap();
    assert!(checked.compilation.is_some(), "{:?}", checked.diagnostics);
    assert_eq!(checked.diagnostics[0].code, "unused-parameter");
}

#[test]
fn rust_unused_parameter_targets_the_declared_function() {
    for (name, spelling) in [("match", "r#match"), ("cost", "cost")] {
        let mut v = input(&format!("from \"entry.rs\" import {name}\nlet a=[1] let b={name}(a.value)"));
        let code = format!(
            "// fn {spelling}\r\npub fn {name}ing()->i64 {{ 1 }}\r\npub async fn {spelling}(r#type:i64)->i64 {{ 2 }}"
        );
        v.add("entry.rs", code.as_str());
        let checked = Frontend::new(no_sql).check(&v).unwrap();
        assert!(checked.compilation.is_some(), "{:?}", checked.diagnostics);
        let [warning] = checked.diagnostics.as_slice() else { panic!("{:?}", checked.diagnostics) };
        assert_eq!(warning.code, "unused-parameter");
        assert_eq!(warning.message, format!("unused parameter type in {name}"));
        assert_eq!(warning.line, 3);
        assert_eq!(warning.offset, code.rfind(name).unwrap());
    }
}

#[test]
fn editor_stops_between_views_when_the_snapshot_is_withdrawn() {
    use std::cell::Cell;
    use tl_core::{Map, Result, invalid};
    use tl_graph::{Field, Schema, TypeSpec};
    use tl_source::Vfs;

    struct Snapshot(InMemoryVfs, Cell<bool>);
    impl Vfs for Snapshot {
        fn paths(&self) -> Vec<String> {
            self.0.paths()
        }
        fn read(&self, path: &str) -> Result<Vec<u8>> {
            self.0.read(path)
        }
        fn ensure_current(&self) -> Result<()> {
            if self.1.get() { Err(invalid("withdrawn")) } else { Ok(()) }
        }
    }

    let view = Snapshot(input("let a=sql`SELECT 1 AS x` let b=sql`SELECT 2 AS x`"), Cell::new(false));
    let calls = Cell::new(0);
    let mut compiler = Frontend::new(|_: &str, _: &Map<String, Schema>| {
        calls.set(calls.get() + 1);
        if calls.get() == 1 {
            view.1.set(true);
        }
        Ok(vec![Field::new("x", TypeSpec::Int)])
    });
    let mut diagnostics = || {
        tl_lsp::Editor::default().request(
            &mut compiler,
            &view,
            "main.tlane",
            "textDocument/diagnostic",
            &serde_json::Value::Null,
        )
    };
    assert!(diagnostics().is_err());
    assert_eq!(calls.get(), 1);
    view.1.set(false);
    assert_eq!(diagnostics().unwrap()["items"], serde_json::json!([]));
    assert_eq!(calls.get(), 3);
}
