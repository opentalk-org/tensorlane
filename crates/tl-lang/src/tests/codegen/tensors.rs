use super::{LIB, PYTHON, RUST, fixtures};
use crate::{Frontend, generate, tests::inspect};
use tl_graph::TypeSpec::{List, Nullable, Tensor};
use tl_source::InMemoryVfs;

const SCHEMA: &str = "type Row { blocks: list[tensor[f64, 4]?]? flags: tensor[bool, 2] }";

#[test]
fn shaped_constants_check_each_axis_and_element_before_execution() {
    let mut repo = InMemoryVfs::default();
    let mut compiler = Frontend::new(fixtures::no_sql);
    for (data, valid) in [
        ("[[1,2],[3,255]]", true),
        ("[1,2,3,4]", false),
        ("[[1],[2,3,4]]", false),
        ("[[1,2],[3,256]]", false),
        ("[[1,2],[3,none]]", false),
        ("[[1,true],[3,4]]", false),
    ] {
        repo.add(
            "schema.tlane",
            format!(
                "type Image {{ pixels:tensor[u8,2,2] }}
             type Row {{ images:list[Image?] }}
             let row: Row = [{{ images: [none, {{ pixels: {data} }}] }}]"
            ),
        );
        // Declared records require current generated types. Without them
        // every case would fail the stale-types gate, not the tensor checks.
        for (path, text) in generate(&repo).unwrap() {
            repo.add(&path, text);
        }
        let result = compiler.compile(&repo);
        let stale = result.as_ref().is_err_and(|error| error.to_string().contains("stale"));
        assert!(!stale, "{data}: generated types must be current");
        assert_eq!(result.is_ok(), valid, "{data}");
    }
}

fn copy(source: &str, body: &str, generated: &str) {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "schema.tlane",
        format!(r#"{SCHEMA} from "{source}" import copy external rows:Row let out=copy(rows)"#),
    );
    repo.add(source, body);
    let modules = generate(&repo).unwrap();
    for (path, text) in &modules {
        repo.add(path, text.as_str());
    }

    // Without verified source declarations a header alone cannot prove
    // that the nested vector represents a tensor rather than a nested list.
    let error = inspect(&repo, source, "copy").unwrap_err().to_string();
    assert!(error.contains("list"), "{error}");

    let mut compiler = Frontend::new(fixtures::no_sql);
    let checked = compiler.compile(&repo).unwrap();
    let schema = &checked.names.tables["schema.tlane:out"].schema;
    let tensor = Tensor(vec!["f64".into(), "4".into()]);
    assert_eq!(schema[0].ty, Nullable(Box::new(List(Box::new(Nullable(Box::new(tensor)))))));
    assert_eq!(schema[1].ty, Tensor(vec!["bool".into(), "2".into()]));
    assert!(modules[PYTHON].contains("flags: list[bool]"));

    let drifted = modules[generated].replace("blocks:", "other:");
    assert_ne!(drifted, modules[generated]);
    repo.add(generated, drifted);
    let stale = compiler.check(&repo).unwrap();
    assert!(stale.compilation.is_none());
    assert!(stale.diagnostics.iter().any(|d| d.file == generated && d.code == "stale-types"));
    repo.add(generated, modules[generated].as_str());
    compiler.compile(&repo).unwrap();
    repo.add("schema.tlane", "type Row { blocks:list[list[float]] }");
    assert!(compiler.compile(&repo).is_err());
}

#[test]
fn python_tensor_lists_keep_the_checked_source_schema() {
    copy("ops/copy.py", "from ._types import Row\ndef copy(x:Row)->Row: return x", PYTHON);
}

#[test]
fn rust_tensor_lists_keep_the_checked_source_schema() {
    copy(LIB, "mod types; use types::Row; pub fn copy(x:Row)->Row {x}", RUST);
}

#[test]
fn invalid_tensor_elements_never_reach_a_generated_module() {
    for dtype in ["missing", "while", "String"] {
        let mut repo = InMemoryVfs::default();
        repo.add("types.tlane", format!("type Row {{ data:list[tensor[{dtype}, 2]] }}"));
        let error = generate(&repo).expect_err(dtype).to_string();
        assert!(error.contains(dtype), "{error}");
    }
}

#[test]
fn rust_half_tensors_use_the_stable_worker_type() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "schema.tlane",
        format!(
            r#"type Row {{ samples:tensor[f16,2] }}
           from "{LIB}" import copy external rows:Row let out=copy(rows)"#
        ),
    );
    repo.add(LIB, "mod types; use types::Row; pub fn copy(x:Row)->Row {x}");
    let modules = generate(&repo).unwrap();
    assert!(modules[RUST].contains("samples: Vec<::rs_worker::f16>"), "{}", modules[RUST]);
    for (path, text) in modules {
        repo.add(&path, text);
    }
    let compiled = Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
    assert_eq!(
        compiled.names.tables["schema.tlane:out"].schema[0].ty,
        Tensor(vec!["f16".into(), "2".into()])
    );
}

fn project(input: &str, parameter: &str) -> tl_core::Result<tl_graph::Compilation> {
    let mut repo = InMemoryVfs::default();
    let (definition, source) = if input.starts_with("tensor") {
        (format!("external rows:{{x:{input}}}"), "rows.x")
    } else {
        ("let rows=emit()".into(), "rows")
    };
    repo.add(
        "pipeline.tlane",
        format!(r#"from "{LIB}" import emit, measure {definition} let count=measure({source})"#),
    );
    let output = if input.starts_with("tensor") { "Tensor" } else { input };
    repo.add(
        LIB,
        format!(
            "use rs_worker::{{Tensor, f16 as Half}};
             pub fn emit()->{output} {{ Tensor::new(vec![2], vec![Default::default(); 2]).unwrap() }}
             pub fn measure(x:{parameter})->i64 {{ std::mem::size_of_val(&x) as i64 }}"
        ),
    );
    Frontend::new(fixtures::no_sql).compile(&repo)
}

#[test]
fn rust_dynamic_tensor_shapes_keep_the_element_type() {
    for (input, param, dtype) in [
        ("Tensor", "Tensor<f64>", "f64"),
        ("Tensor<u8>", "Tensor<u8>", "u8"),
        ("Tensor<Half>", "Vec<Half>", "f16"),
    ] {
        let c = project(input, param).unwrap();
        assert_eq!(c.names.tables["pipeline.tlane:rows"].schema[0].ty, Tensor(vec![dtype.into()]));
    }
    for (input, param) in
        [("Tensor", "Tensor<f32>"), ("Tensor<i16>", "Tensor<u16>"), ("Tensor<f32>", "Tensor<Half>")]
    {
        let error = project(input, param).unwrap_err();
        assert!(error.to_string().contains("type mismatch"), "{error}");
    }
}

#[test]
fn shaped_tensor_inputs_bind_by_element_type_without_erasing_shape() {
    for parameter in ["Tensor<Half>", "Vec<Half>"] {
        let c = project("tensor[f16,2]", parameter).expect("compatible half-precision tensor");
        let input = &c.names.tables["pipeline.tlane:rows"];
        let output = &c.names.tables["pipeline.tlane:count"];
        assert_eq!(input.schema[0].ty, Tensor(vec!["f16".into(), "2".into()]));
        assert_eq!(c.graph.nodes[&output.row.node].inputs["pos:0"], input.columns["x"]);
        for source in ["tensor", "tensor[f32,2]", "tensor[f16,2]?"] {
            let error = project(source, parameter).expect_err(source);
            assert!(error.to_string().contains("type mismatch"), "{error}");
        }
    }
}
