use crate::leaf::Annotation;
use crate::{codegen::generate, leaf::inspect, syntax::parse};
use tl_core::Map;
use tl_source::{InMemoryVfs, Vfs};

#[test]
fn stale_generated_types_block_compilation() {
    let mut repo = InMemoryVfs::default();
    repo.add("input.tlane", "type Row { id: int } external rows: Row");
    let mut frontend = crate::Frontend::new(
        |_: &str, _: &Map<String, tl_graph::Schema>| -> tl_core::Result<tl_graph::Schema> { unreachable!() },
    );
    for (file, source) in crate::generate(&repo).unwrap() {
        repo.add(&file, source);
    }
    frontend.compile(&repo).unwrap();
    let path = "ops/_types.py";
    repo.add(path, format!("{}\n", repo.text(path).unwrap()));
    let err = frontend.compile(&repo).unwrap_err().to_string();
    assert!(err.contains(path) && err.contains("codegen"), "{err}");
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
        from "@dep/c/src/lib.rs" import foreign_op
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
    inspect(&repo, "a/src/lib.rs", "total").unwrap();
    inspect(&repo, "b/src/lib.rs", "label").unwrap();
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
    repo.add(
        "src/lib.rs",
        "pub mod types; use types::Event; pub fn report()->impl Iterator<Item=Event>{std::iter::empty()}",
    );
    let files = generate(&repo, &Map::from([("app.tlane".into(), items)])).unwrap();
    for (name, src) in files {
        repo.add(&name, src);
    }
    let sig = inspect(&repo, "src/lib.rs", "report").unwrap();
    assert_eq!(
        sig.output,
        Annotation::Iterator(Box::new(Annotation::Union(vec!["Count".into(), "Vector".into()])))
    );
}
