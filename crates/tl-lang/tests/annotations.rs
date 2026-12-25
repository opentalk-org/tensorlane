mod fixtures;

use fixtures::no_sql;
use tl_graph::TypeSpec;
use tl_lang::{Frontend, generate};
use tl_source::{InMemoryVfs, Vfs};

fn project(text: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add("pipeline.tlane", format!("from \"ops/ops.py\" import double\nlet rows=[1,2]\n{text}"));
    repo.add("ops/ops.py", "def double(x:int)->int: return 2*x");
    for (name, source) in generate(&repo).unwrap() {
        repo.add(&name, source);
    }
    repo
}

#[test]
fn table_annotations_constrain_computed_and_referenced_values() {
    for expr in [
        "rows",
        "double(rows)",
        "[...rows,...rows]",
        "rows@main",
        "loop(max_iters=1) { let a=rows return a }",
        "alias(rows)",
    ] {
        let mut compiler = Frontend::new(no_sql);
        let source = |ty: &str| project(&format!("fn alias(t) {{ return t }} let out:{ty}={expr}"));
        let error = compiler.compile(&source("str")).expect_err(expr).to_string();
        assert!(error.contains("type") && error.contains("out"), "{expr} {error}");
        let good = compiler.compile(&source("int")).unwrap();
        assert_eq!(good.names.tables["pipeline.tlane:out"].schema[0].ty, TypeSpec::Int);
    }
}

#[test]
fn record_annotations_require_compatible_fields() {
    for fields in ["name:int", "value:str", "value:int extra:bool"] {
        let source = format!("type Row {{ {fields} }} let out:Row=double(rows)");
        let err = Frontend::new(no_sql).compile(&project(&source)).unwrap_err();
        assert!(err.to_string().contains("out"), "{err}");
    }
}

#[test]
fn secrets_cannot_silently_change_declared_type_or_destructure() {
    for pattern in ["token:int", "(token,extra)"] {
        let source = format!("let {pattern}=secret(\"TOKEN\")");
        let err = Frontend::new(no_sql).compile(&project(&source)).unwrap_err();
        assert!(err.to_string().contains("secret"), "{err}");
    }
    Frontend::new(no_sql).compile(&project("let token:str=secret(\"TOKEN\")")).unwrap();
}

#[test]
fn generated_nullable_elements_are_shallow_cells_for_both_leaf_languages() {
    for (file, leaf) in [
        ("ops/main.py", "from ._types import Row\ndef copy(x:Row)->Row: return x"),
        ("ops/src/lib.rs", "mod types; use types::Row; pub fn copy(x:Row)->Row {x}"),
    ] {
        let mut repo = InMemoryVfs::default();
        repo.add("pipeline.tlane",format!("type Row {{ items:list[int?]? }} from \"{file}\" import copy external rows:Row let out=copy(rows)"));
        repo.add(file, leaf);
        for (name, source) in generate(&repo).unwrap() {
            repo.add(&name, source);
        }
        let compiled = Frontend::new(no_sql).compile(&repo).unwrap();
        use TypeSpec::{Int, List, Nullable};
        assert_eq!(
            compiled.names.tables["pipeline.tlane:out"].schema[0].ty,
            Nullable(Box::new(List(Box::new(Nullable(Box::new(Int))))))
        );
    }
}

#[test]
fn nullable_wrapper_cannot_hide_a_nested_stored_list() {
    let mut repo = InMemoryVfs::default();
    repo.add("pipeline.tlane", "from \"wrapper.py\" import bad let out=bad()");
    repo.add(
        "wrapper.py",
        "from typing import Iterator\ndef bad()->Iterator[list[list[int] | None]]: yield [[1]]",
    );
    let err = Frontend::new(no_sql).compile(&repo).unwrap_err();
    assert!(err.to_string().contains("list"), "{err}");
}

#[test]
fn unknown_literal_fields_do_not_disappear_behind_null_padding() {
    let repo = project("type Row {id:int note:str?} let out:Row=[{id:1, typo:\"lost\"}]");
    let err = Frontend::new(no_sql).compile(&repo).unwrap_err();
    assert!(err.to_string().contains("typo"), "{err}");
}

#[test]
fn declared_record_identity_survives_versions_macro_and_loop_exports() {
    for source in ["seed@main", "alias(seed)", "round.result", "round"] {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "pipeline.tlane",
            format!(
                r#"
            type A {{ x:int }} type B {{ x:int }} type Event = A | B
            from "ops/test.py" import read
            external seed:B
            fn alias(t) {{return t}}
            let round=loop(max_iters=1) {{ let result=seed return result }}
            let consume=read({source})
        "#
            ),
        );
        repo.add("ops/test.py", "from ._types import Event\ndef read(x:Event)->int: return x.x");
        for (name, text) in generate(&repo).unwrap() {
            repo.add(&name, text);
        }
        let c = Frontend::new(no_sql).compile(&repo).unwrap_or_else(|e| panic!("{source} {e}"));
        let id = &c.names.tables["pipeline.tlane:consume"].row.node;
        let tl_graph::OpKind::Compute { call, .. } = &c.graph.nodes[id].kind else { panic!() };
        let tl_graph::Arg::Input { value: tl_graph::Projection::Record(tag, _), .. } = &call.args["pos:0"]
        else {
            panic!()
        };
        assert_eq!(tag, "B");
    }
}

#[test]
fn empty_macro_list_element_uses_the_caller_type() {
    let mut repo = InMemoryVfs::default();
    repo.add("other.tlane", "fn build(){return []}");
    repo.add(
        "pipeline.tlane",
        r#"
       import "other.tlane" as m
       type Child { x:int }
       let t:list[Child?]?=m.build()
    "#,
    );
    for (name, body) in generate(&repo).unwrap() {
        repo.add(&name, body);
    }
    let c = Frontend::new(no_sql).compile(&repo).unwrap();
    use TypeSpec::{Int, List, Nullable, Record};
    // A flat list element carries its record layout (index.rs list_element).
    let child = Record("Child".into(), vec![tl_graph::Field::new("x", Int)]);
    let ty = Nullable(Box::new(List(Box::new(Nullable(Box::new(child))))));
    assert_eq!(c.names.tables["pipeline.tlane:t"].schema[0].ty, ty);
    let unchanged = repo.text("pipeline.tlane").unwrap().replace("list[Child?]", "list[Missing?]");
    repo.add("pipeline.tlane", unchanged);
    assert!(Frontend::new(no_sql).compile(&repo).is_err());
}

#[test]
fn external_tensor_fields_require_supported_element_types() {
    let source = |text: &str| {
        let mut repo = InMemoryVfs::default();
        repo.add("pipeline.tlane", text);
        repo
    };
    let mut compiler = Frontend::new(no_sql);
    for dtype in ["bool", "i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "f16", "f32", "f64"] {
        let code = format!("external rows: {{ data:tensor[{dtype},2] }}");
        let good = compiler.compile(&source(&code)).unwrap();
        assert_eq!(
            good.names.tables["pipeline.tlane:rows"].schema[0].ty,
            TypeSpec::Tensor(vec![dtype.into(), "2".into()])
        );
    }
    for code in [
        "external rows: { data:tensor[Missing,2] }",
        "external rows: { data:list[tensor[Missing,2]?]? }",
        "let rows:tensor[Missing,2]=[]",
    ] {
        let err = compiler.compile(&source(code)).expect_err(code);
        assert!(err.to_string().contains("Missing"), "{err}");
    }
}

fn literal_argument(file: &str, leaf: &str) {
    use tl_graph::{Arg, OpKind};
    let mut repo = InMemoryVfs::default();
    let source = |arg: &str| {
        format!(
            r#"
        type Row {{ id:int note:str? }}
        from "{file}" import copy
        let actual=copy({arg})
        let explicit=copy({{note:none, id:1}})
    "#
        )
    };
    repo.add("pipeline.tlane", source("{id:1}"));
    repo.add(file, leaf);
    for (name, text) in generate(&repo).unwrap() {
        repo.add(&name, text);
    }
    let mut compiler = Frontend::new(no_sql);
    let c = compiler.compile(&repo).unwrap();
    let actual = &c.names.tables["pipeline.tlane:actual"].row.node;
    assert_eq!(actual, &c.names.tables["pipeline.tlane:explicit"].row.node);
    let OpKind::Compute { call, .. } = &c.graph.nodes[actual].kind else { panic!() };
    let Arg::Record(tag, fields) = &call.args["pos:0"] else { panic!() };
    assert_eq!(tag, "Row");
    assert_eq!(fields.len(), 2);
    assert!(matches!(&fields["id"], Arg::Literal(v) if v == "1"));
    assert!(matches!(&fields["note"], Arg::Literal(v) if v == "null"));
    for bad in ["{note:none}", "{id:1,typo:none}", "{id:1,note:3}", "{id:none}"] {
        repo.add("pipeline.tlane", source(bad));
        compiler.compile(&repo).expect_err(bad);
    }
}

#[test]
fn python_record_arguments_omit_only_nullable_fields() {
    literal_argument("ops/main.py", "from ._types import Row\ndef copy(x:Row)->Row: return x");
}

#[test]
fn rust_record_arguments_omit_only_nullable_fields() {
    literal_argument("ops/src/lib.rs", "mod types; use types::Row; pub fn copy(x:Row)->Row {x}");
}

#[test]
fn constructor_constants_retain_named_alternatives_and_normalize_lists() {
    use tl_graph::{Arg, OpKind};
    let mut repo = InMemoryVfs::default();
    repo.add(
        "pipeline.tlane",
        r#"
        type A { n:int }
        type B { n:int }
        type Choice=A|B
        from "ops/main.py" import Invoke
        let config:B={n:7}
        let weights=[1,2]
        op a=Invoke((config,weights))
        op b=Invoke((config,[1,2]))
        let left=a()
        let right=b()
    "#,
    );
    repo.add(
        "ops/main.py",
        r#"from ._types import Choice
class Invoke:
    def __init__(self, config:tuple[Choice,list[int]]):
        self.config = config
    def __call__(self) -> int:
        return self.config[0].n + sum(self.config[1])
"#,
    );
    for (name, source) in generate(&repo).unwrap() {
        repo.add(&name, source);
    }
    let compiled = Frontend::new(no_sql).compile(&repo).unwrap();
    let node = &compiled.names.tables["pipeline.tlane:left"].row.node;
    assert_eq!(node, &compiled.names.tables["pipeline.tlane:right"].row.node);
    let OpKind::Compute { call, .. } = &compiled.graph.nodes[node].kind else { panic!() };
    let Arg::Tuple(items) = &call.constructor["pos:0"] else { panic!() };
    assert!(matches!(&items[0], Arg::Record(tag,_) if tag=="B"));
    assert!(matches!(&items[1], Arg::List(values) if values.len()==2));
}
