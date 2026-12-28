use super::{LIB, PYTHON, RUST, fixtures};
use crate::{Frontend, generate};
use tl_source::InMemoryVfs;

#[test]
fn unrepresentable_identifiers_are_diagnosed_before_emitting_files() {
    for (name, source) in [
        ("pass", "type pass { id:int }"),
        ("class", "type Event { class:str }"),
        ("while", "type A { x:int } type B { y:int } type while = A | B"),
        ("self", "type Event { self:str }"),
    ] {
        let mut repo = InMemoryVfs::default();
        repo.add("schema.tlane", source);
        if name == "self" {
            repo.add("pipeline.tlane", format!(r#"import "schema.tlane" from "{LIB}" import read"#));
            repo.add(LIB, "mod types; use types::Event; pub fn read(x:Event)->Event { x }");
        }
        let err = generate(&repo).expect_err(source).to_string();
        assert!(err.contains(name), "{err}");
    }
}

#[test]
fn rust_keywords_round_trip_as_raw_identifiers() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "schema.tlane",
        format!(
            r#"type match {{ pub:int gen:str }} from "{LIB}" import copy
                  external rows:match let out=copy(rows)"#
        ),
    );
    repo.add(LIB, "mod types; use types::r#match as Row; pub fn copy(x:Row)->Row { x }");
    let generated = generate(&repo).unwrap();
    let rust = &generated[RUST];
    for declaration in ["struct r#match", "pub r#pub: i64", "pub r#gen: String"] {
        assert!(rust.contains(declaration), "{rust}");
    }
    for (path, text) in generated {
        repo.add(&path, text);
    }
    let c = Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
    assert_eq!(c.names.tables["schema.tlane:out"].schema[0].name, "pub");
}

#[test]
fn generated_records_cannot_shadow_their_own_imports() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "schema.tlane",
        format!(
            r#"
          type dataclass {{ id:int }} type datetime {{ time:timestamp }}
          type Path {{ file:blob }} type Blob {{ file:blob }}
          type String {{ label:str }} type Record {{ label:str }}
          from "ops/path.py" import copy from "{LIB}" import read
          external paths:Path external blobs:Blob
          let py_output=copy(paths) let rs_output=read(blobs)"#
        ),
    );
    repo.add("ops/path.py", "from ._types import Path\ndef copy(x:Path)->Path: return x");
    repo.add(LIB, "mod types; use types::{Blob, Record, String}; pub fn read(x:Blob)->Blob { x }");
    let generated = generate(&repo).unwrap();
    let python = &generated[PYTHON];
    assert!(python.contains(".dataclass\nclass Path"));
    assert!(python.contains("file: _pathlib.Path"));
    assert!(python.contains("time: _datetime.datetime"));
    let rust = &generated[RUST];
    assert!(rust.contains("file: ::rs_worker::Blob"));
    assert!(rust.contains("label: ::std::string::String"));
    assert!(!rust.contains("use rs_worker::"));
    for (path, text) in generated {
        repo.add(&path, text);
    }
    let c = Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
    for key in ["schema.tlane:py_output", "schema.tlane:rs_output"] {
        assert_eq!(c.names.tables[key].schema[0].name, "file");
    }
}

#[test]
fn generated_rust_names_do_not_change_byte_or_tensor_cells() {
    for (record, cell) in [("u8", "bytes"), ("f32", "tensor[f32, 4]")] {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "schema.tlane",
            format!(
                r#"
                type {record} {{ id:int }} type Container {{ data:{cell} }}
                from "{LIB}" import copy
                external rows:{record}
                let out=copy(rows, @batch<=8)"#
            ),
        );
        repo.add(
            LIB,
            format!(
                "mod types; use types::{{{record}, Container}};
             pub fn copy(x: Vec<{record}>) -> Vec<{record}> {{ x }}"
            ),
        );
        let generated = generate(&repo).unwrap();
        assert!(generated[RUST].contains(&format!("Vec<::core::primitive::{record}>")));
        for (path, text) in generated {
            repo.add(&path, text);
        }
        let c = Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
        assert_eq!(c.names.tables["schema.tlane:out"].schema[0].name, "id");
    }
}

#[test]
fn multiline_source_names_stay_inside_the_generated_header() {
    let mut repo = InMemoryVfs::default();
    repo.add("schema\r\nline.tlane", format!(r#"type Row {{ id:int }} from "{LIB}" import copy"#));
    repo.add(LIB, "mod types; use types::Row; pub fn copy(x:Row)->Row { x }");
    let generated = generate(&repo).unwrap();
    for file in [PYTHON, RUST] {
        let first = generated[file].lines().next().unwrap();
        assert!(first.contains(r"schema\r\nline.tlane"), "{first}");
    }
    for (path, text) in &generated {
        repo.add(path, text.as_str());
    }
    assert_eq!(generate(&repo).unwrap(), generated);
    Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
}
