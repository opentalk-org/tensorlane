use tl_core::*;
use tl_lang::{codegen::generate, leaf, syntax::parse};

#[test]
fn showcase_generated_files_match_exactly() {
    let mut repo = InMemoryVfs::default();
    let mut modules = Map::new();
    for (name, src) in [
        ("types.tlane", include_str!("../../../docs/example/types.tlane")),
        ("pipeline.tlane", include_str!("../../../docs/example/pipeline.tlane")),
        ("models/bge.tlane", include_str!("../../../docs/example/models/bge.tlane")),
    ] {
        modules.insert(name.to_string(), parse(src).unwrap());
    }
    repo.add("ops/dsp/src/lib.rs", include_str!("../../../docs/example/ops/dsp/src/lib.rs"));
    repo.add("ops/train.py", include_str!("../../../docs/example/ops/train.py"));
    let generated = generate(&repo, &modules).unwrap();
    assert_eq!(generated.len(), 2);
    assert_eq!(generated["ops/_types.py"], include_str!("../../../docs/example/ops/_types.py"));
    assert_eq!(generated["ops/dsp/src/types.rs"], include_str!("../../../docs/example/ops/dsp/src/types.rs"));
    for (file, src) in generated {
        repo.add(&file, src);
    }
    leaf::validate_sources(&repo).unwrap();
    leaf::inspect(&repo, "ops/dsp/src/lib.rs", "vad_segment").unwrap();
    leaf::inspect(&repo, "ops/train.py", "TrainOp").unwrap();
}

#[test]
fn crate_scope_and_dependencies() {
    let mut repo = InMemoryVfs::default();
    let app = parse(
        r#"
        type Group { data: list[Member] }
        type Member { id: int }
        type Other { label: str? }
        from "a/src/lib.rs" import total
        from "b/src/lib.rs" import label
        from "@dep/c/src/lib.rs" import external
    "#,
    )
    .unwrap();
    let dep = parse("type Foreign { id: str }").unwrap();
    repo.add(
        "a/src/lib.rs",
        "mod types; use types::Group; pub fn total(group: Group) -> i64 { group.data.len() as i64 }",
    );
    repo.add(
        "b/src/lib.rs",
        "mod types; use types::Other as Row; pub fn label(r: Row)->Option<String> {r.label}",
    );
    let modules = Map::from([("app.tlane".into(), app), ("@dep/types.tlane".into(), dep)]);
    let generated = generate(&repo, &modules).unwrap();
    assert_eq!(generated.len(), 3);
    let py = &generated["ops/_types.py"];
    assert!(py.find("class Member") < py.find("class Group"));
    assert!(!py.contains("Foreign"));
    let a = &generated["a/src/types.rs"];
    assert!(a.contains("Vec<Member>"));
    assert!(a.contains("struct Member"));
    assert!(!a.contains("Other"));
    let b = &generated["b/src/types.rs"];
    assert!(b.contains("label: Option<String>"));
    assert!(!b.contains("Group"));
    for (file, src) in generated {
        repo.add(&file, src);
    }
    leaf::inspect(&repo, "a/src/lib.rs", "total").unwrap();
    leaf::inspect(&repo, "b/src/lib.rs", "label").unwrap();
}

#[test]
fn reject_deep_records_and_invalid_unions() {
    let repo = InMemoryVfs::default();
    for src in [
        "type Parent { children: list[Parent] }",
        "type A { val: B } type B { id: int }",
        "type A { val: list[B] } type B { ids: list[int] }",
        "type A { val: list[Unknown] }",
        "type A { val: bool } type B = A | Unknown",
        "type A { val: bool } type B = A | A",
    ] {
        let result = parse(src).and_then(|items| generate(&repo, &Map::from([("file.tlane".into(), items)])));
        assert!(result.is_err(), "{src}");
    }
}

#[test]
fn rust_union_outputs_and_tensor_fields() {
    let mut repo = InMemoryVfs::default();
    let items = parse(
        r#"
type Vector { data: tensor[f32, 8] }
type Count { n: int }
type Event = Vector | Count
from "src/lib.rs" import report
"#,
    )
    .unwrap();
    repo.add("src/lib.rs", "pub mod types; use types::Event; pub fn report()->Vec<Event>{vec![]}");
    let files = generate(&repo, &Map::from([("app.tlane".into(), items)])).unwrap();
    for (name, src) in files {
        repo.add(&name, src);
    }
    let sig = leaf::inspect(&repo, "src/lib.rs", "report").unwrap();
    assert!(sig.yields);
    assert_eq!(sig.returns, [TypeSpec::Named("Vector".into()), TypeSpec::Named("Count".into())]);
}
