use super::{PYTHON, fixtures};
use crate::{Frontend, generate};
use tl_core::{Result, Set};
use tl_graph::{
    Arg, Delivery, Field, InputSpec, OpKind, Projection,
    TypeSpec::{self, Int, List, Nullable, Record, Str},
};
use tl_source::InMemoryVfs;

fn member() -> TypeSpec {
    Record(
        "Member".into(),
        vec![Field { name: "z".into(), key: true, ty: Int }, Field::new("a", Nullable(Box::new(Str)))],
    )
}

fn generated(repo: &mut InMemoryVfs) -> Result<()> {
    for (path, text) in generate(repo)? {
        repo.add(&path, text);
    }
    Ok(())
}

#[test]
fn nullable_record_lists_use_the_declaring_module_even_for_empty_cells() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("child.tlane", "type Member { key z:int a:str? }");
    repo.add("group.tlane", r#"import "child.tlane" type Group { data:list[Member?]? }"#);
    repo.add("ops/copy.py", "from ._types import Group\ndef copy(x:Group)->Group: return x");
    repo.add(
        "main.tlane",
        r#"
        import "group.tlane"
        from "ops/copy.py" import copy
        external ext:Group
        let rows:Group=[{data:[{z:3},none]}, {data:[]}, {}]
        let copied=copy(rows)
        let literal=copy({data:[{z:7},none]})
    "#,
    );
    generated(&mut repo)?;
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let ty = Nullable(Box::new(List(Box::new(Nullable(Box::new(member()))))));
    assert_eq!(ty.to_string(), "list[Member?]?");
    for name in ["ext", "rows", "copied", "literal"] {
        let table = &c.names.tables[&format!("main.tlane:{name}")];
        assert_eq!(table.schema[0].ty, ty);
        assert_eq!(c.graph.nodes[&table.row.node].outputs[""], table.schema);
    }
    let table = &c.names.tables["main.tlane:rows"];
    let OpKind::Input(InputSpec::Inline(rows)) = &c.graph.nodes[&table.row.node].kind else { panic!() };
    assert_eq!(rows[1][0], "[]");
    assert_eq!(rows[2][0], "null");
    let values: serde_json::Value = serde_json::from_str(&rows[0][0]).unwrap();
    assert_eq!(values, serde_json::json!([{"z":3, "a":null}, null]));
    Ok(())
}

#[test]
fn generated_record_lists_preserve_row_and_iterator_delivery() -> Result<()> {
    for (path, source) in [
        (
            "ops/f.py",
            "from typing import Iterator\nfrom ._types import Member, Group
def size(xs:list[Member])->int: return len(xs)
def cells(xs:Iterator[list[Member]])->Iterator[list[Member]]: yield from xs
def copy(x:Group)->Group: return x",
        ),
        (
            "ops.rs",
            "mod types; use types::{Member, Group};
pub fn size(xs:Vec<Member>)->i64 {xs.len() as i64}
pub fn cells(xs:impl Iterator<Item=Vec<Member>>)->impl Iterator<Item=Vec<Member>>{xs}
pub fn copy(x:Group)->Group {x}",
        ),
    ] {
        let mut repo = InMemoryVfs::default();
        repo.add(path, source);
        repo.add(
            "main.tlane",
            format!(
                r#"
            from "{path}" import size, cells, copy
            type Group {{ data:list[Member?]? }}
            type Member {{ key z:int a:str? }}
            let rows:list[Member]=[[{{z:1}}],[]]
            let mapped=size(rows)
            let copied=cells(rows group all)
            external groups:Group
            let out=copy(groups)
        "#
            ),
        );
        let files = generate(&repo)?;
        assert!(files[PYTHON].contains("data: list[Member | None] | None"));
        if path.ends_with(".rs") {
            assert!(files["types.rs"].contains("data: Option<Vec<Option<Member>>>"));
        }
        for (path, source) in files {
            repo.add(&path, source);
        }
        let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
        let rows = &c.names.tables["main.tlane:rows"];
        assert_eq!(rows.schema[0].ty, List(Box::new(member())));
        assert_eq!(c.names.tables["main.tlane:copied"].schema, rows.schema);
        for (name, kind) in [("mapped", Delivery::Row), ("copied", Delivery::Iterator)] {
            let node = &c.graph.nodes[&c.names.tables[&format!("main.tlane:{name}")].row.node];
            let OpKind::Compute { call, .. } = &node.kind else { panic!() };
            let Arg::Input { value: Projection::Slot(slot), delivery, .. } = &call.args["pos:0"] else {
                panic!()
            };
            assert_eq!(kind, *delivery);
            assert_eq!(node.inputs[slot], rows.columns["value"]);
        }
        if path.ends_with(".rs") {
            let names = Set::from(["size".into(), "cells".into(), "copy".into()]);
            let (_, wrapper, _, _) = tl_leaf::rust_worker(&repo, path, &names)?;
            assert!(wrapper.contains("record_list"));
        }
    }
    Ok(())
}

#[test]
fn stored_list_children_must_be_named_flat_and_match_by_type() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    let mut frontend = Frontend::new(fixtures::no_sql);
    for (declaration, message) in [
        ("type Parent { rows:list[Child] } let values:list[Parent?]?=[none]", "list-free"),
        ("type Parent { rows:list[Child] } external xs:{values:list[Parent]}", "list-free"),
        ("type Other {z:int} let xs:list[Other]=[[]] let bad:list[Child]=xs", "type mismatch"),
    ] {
        repo.add("main.tlane", format!("type Child {{z:int}} {declaration}"));
        generated(&mut repo)?;
        let error = frontend.compile(&repo).unwrap_err().to_string();
        assert!(error.contains(message), "{declaration}: {error}");
    }
    repo.add("main.tlane", "type Child {rows:list[Parent?]?} type Parent {rows:list[Child?]?}");
    assert!(generate(&repo).is_err());
    Ok(())
}

#[test]
fn empty_inline_list_identity_includes_child_order_and_keys() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    let mut frontend = Frontend::new(fixtures::no_sql);
    let mut nodes = Set::new();
    for fields in ["x:int y:str", "y:str x:int", "y:str key x:int", "x:int z:blob"] {
        repo.add("main.tlane", format!("type Child {{{fields}}} let rows:list[Child]=[[]]"));
        generated(&mut repo)?;
        let c = frontend.compile(&repo)?;
        let table = &c.names.tables["main.tlane:rows"];
        assert!(nodes.insert(table.row.node.clone()), "{fields}");
        assert_eq!(table.schema[0].ty.contains_blob(), fields.ends_with(":blob"));
    }
    Ok(())
}

#[test]
fn erased_record_contracts_change_identity_but_projection_aliases_do_not() -> Result<()> {
    for (path, body) in [
        (
            "ops/f.py",
            "from typing import Iterator
from ._types import Group, Unit
def cells()->Iterator[list[Unit]]: yield []
def source()->Group: return Group(8, [])
def flat()->Unit: return Unit(3, [0.0]*4)
def scalar()->int: return 3",
        ),
        (
            "ops.rs",
            "mod types; use types::{Group, Unit};
pub fn cells()->impl Iterator<Item=Vec<Unit>> {std::iter::once(vec![])}
pub fn source()->Group {Group{tag:8, items:Some(vec![])}}
pub fn flat()->Unit {Unit{n:3, v:vec![0.0;4]}}
pub fn scalar()->i64 {3}",
        ),
    ] {
        let mut repo = InMemoryVfs::default();
        repo.add(path, body);
        let mut frontend = Frontend::new(fixtures::no_sql);
        let mut files = None;
        let mut ids = Set::new();
        let mut flat_ids = Set::new();
        let mut cell_ids = Set::new();
        let mut scalar_ids = Set::new();
        // Both tensors occupy four f32 entries. Reordering axes or changing
        // a key changes the declared contract but no generated worker bytes.
        for (key, shape) in [(false, "2,2"), (false, "4"), (true, "2,2")] {
            let marker = if key { "key " } else { "" };
            for label in ["first", "renamed"] {
                repo.add(
                    "main.tlane",
                    format!(
                        r#"
                    type Unit {{ {marker}n:int v:tensor[f32,{shape}] }}
                    type Group {{ tag:int items:list[Unit?]? }}
                    from "{path}" import source, flat, scalar, cells
                    let {label}=source()
                    let selected={label} pick {{items}}
                    let archived={label}@main pick {{items}}
                    let values=cells()
                    let single=flat()
                    let other=scalar()
                "#
                    ),
                );
                let outputs = generate(&repo)?;
                assert_eq!(&outputs, files.get_or_insert_with(|| outputs.clone()));
                for (file, content) in outputs {
                    repo.add(&file, content);
                }
                let c = frontend.compile(&repo)?;
                let table = |name: &str| &c.names.tables[&format!("main.tlane:{name}")];
                let source = table(label);
                let current = table("selected");
                let old = table("archived");
                assert_eq!(current.columns["items"], source.columns["items"]);
                assert_eq!(old.columns["items"].column, Some(1));
                assert_eq!(old.schema, current.schema);
                let version = &c.graph.nodes[&old.row.node];
                assert_eq!(version.outputs[""], source.schema);
                assert!(
                    matches!(&version.kind,OpKind::Input(InputSpec::Version{source: origin,..}) if origin==&source.row.target())
                );
                let fields = vec![
                    Field { name: "n".into(), key, ty: Int },
                    Field::new(
                        "v",
                        TypeSpec::Tensor(format!("f32,{shape}").split(',').map(str::to_owned).collect()),
                    ),
                ];
                assert_eq!(table("single").schema, fields);
                let unit = Record("Unit".into(), fields);
                assert_eq!(table("values").schema[0].ty, List(Box::new(unit.clone())));
                let item = Nullable(Box::new(unit));
                assert_eq!(old.schema[0].ty, Nullable(Box::new(List(Box::new(item)))));
                assert_eq!(
                    ids.insert(source.row.node.clone()),
                    label == "first",
                    "nested {path} {marker} {shape}"
                );
                assert_eq!(
                    flat_ids.insert(table("single").row.node.clone()),
                    label == "first",
                    "flat {path} {marker} {shape}"
                );
                assert_eq!(
                    cell_ids.insert(table("values").row.node.clone()),
                    label == "first",
                    "cells {path} {marker} {shape}"
                );
                scalar_ids.insert(table("other").row.node.clone());
            }
        }
        assert_eq!(scalar_ids.len(), 1, "unrelated output invalidated");
    }
    Ok(())
}
