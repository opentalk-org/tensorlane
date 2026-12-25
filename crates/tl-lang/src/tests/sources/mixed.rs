use super::{Counted, Frontend, Map, Result};
use tl_core::digest;
use tl_graph::{OpKind, Schema, TypeSpec};
use tl_leaf::{Annotation, Sources, inspect_in};

const PIPELINE: &str = r#"from "ops.py" import double
from "lib.rs" import inc
type Point { x: int }
let x=[1,2,3] let y=double(x.value) let z=inc(y.value)
let data=sql`SELECT value FROM ${z} WHERE value>1`"#;
const RUST: &str = "pub fn inc(x:i64)->i64 {x+1}";
const PYTHON: &str = "def double(x:int)->int: return 2*x";

#[test]
fn mixed_compilation_preserves_graph_records_and_column_dependencies() -> Result<()> {
    let mut repo = Counted::default();
    repo.repo.add("main.tlane", PIPELINE);
    repo.repo.add("ops.py", PYTHON);
    repo.repo.add("lib.rs", RUST);
    let generated = crate::generate(&repo.repo)?;
    // Pinned with the original single-crate compiler, including operation identities.
    assert_eq!(
        digest("generated", [serde_json::to_vec(&generated).unwrap()]),
        "8b358c79ed8ec9367c22e0224814a72cf48b3af0aae735218ad14294f3187148"
    );
    for (path, text) in &generated {
        repo.repo.add(path, text.as_str());
    }
    let mut compiler = Frontend::new(|_: &str, inputs: &Map<String, Schema>| Ok(inputs["$in0"].clone()));
    let mut previous = None;
    for round in 1..=3 {
        if round == 3 {
            repo.repo.add("main.tlane", PIPELINE.replace("value>1", "value > 1"));
        }
        let c = compiler.compile(&repo)?;
        assert_eq!(repo.listings.get(), round);
        assert_eq!(repo.reads.borrow().len(), repo.repo.0.len());
        assert!(repo.reads.borrow().values().all(|count| *count == round));
        assert_eq!(
            digest("graph", [serde_json::to_vec(&c.graph).unwrap()]),
            "5325fad14cfa93523775a6ba95a3e00a3592afeaa4b0a2ecac16e20b64a2542a"
        );
        let node = &c.graph.nodes[&c.names.tables["main.tlane:data"].row.node];
        let OpKind::Sql(spec) = &node.kind else { panic!("expected SQL") };
        assert_eq!(spec.columns, [vec!["value"]]);
        let current = (c.names.definitions, node.inputs.clone(), spec.query.clone());
        if let Some(old) = previous.replace(current.clone()) {
            assert_eq!(old, current);
        }
        let parses = &compiler.cache.parses;
        match round {
            1 => {
                for path in ["main.tlane", "lib.rs", "ops.py"] {
                    assert_eq!(parses[path], 1);
                }
            }
            2 => assert!(parses.is_empty()),
            _ => assert_eq!(parses, &Map::from([("main.tlane".into(), 1)])),
        }
    }
    assert_eq!(crate::generate(&repo.repo)?, generated);
    Ok(())
}

#[test]
fn same_width_leaf_edits_invalidate_only_the_changed_parse() -> Result<()> {
    let mut repo = tl_source::InMemoryVfs::default();
    repo.add("main.tlane", PIPELINE.lines().take(4).collect::<Vec<_>>().join("\n"));
    repo.add("ops.py", PYTHON);
    repo.add("lib.rs", RUST);
    for (path, text) in crate::generate(&repo)? {
        repo.add(&path, text);
    }
    let mut frontend = Frontend::new(super::no_sql);
    frontend.compile(&repo)?;
    for (file, symbol, source, edited) in [
        ("ops.py", "double", PYTHON, PYTHON.replace('2', "3")),
        ("lib.rs", "inc", RUST, RUST.replace('1', "2")),
    ] {
        let before = inspect_in(&Sources::new(&repo)?, file, symbol)?;
        assert_eq!(before.params[0].name, "x");
        assert_eq!(before.params[0].ty, Annotation::Cell(TypeSpec::Int));
        assert_eq!(before.output, Annotation::Cell(TypeSpec::Int));
        let initial = frontend.compile(&repo)?;
        assert!(frontend.cache.parses.is_empty());
        repo.add(file, edited);
        let after = inspect_in(&Sources::new(&repo)?, file, symbol)?;
        assert_ne!(before.hash, after.hash);
        assert_eq!(before.output, after.output);
        let changed = frontend.compile(&repo)?;
        assert_eq!(frontend.cache.parses, Map::from([(file.into(), 1)]));
        let table = "main.tlane:z";
        assert_ne!(initial.names.tables[table].row, changed.names.tables[table].row);
        repo.add(file, source);
        assert_eq!(before.hash, inspect_in(&Sources::new(&repo)?, file, symbol)?.hash);
        assert_eq!(initial.names.tables[table].row, frontend.compile(&repo)?.names.tables[table].row);
    }
    Ok(())
}
