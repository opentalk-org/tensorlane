#[path = "../fixtures/mod.rs"]
mod fixtures;
mod optional;

use tl_core::{Map, Result, Set};
use tl_graph::{Field, InputSpec, OpKind, TypeSpec};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

#[test]
fn spread_binds_ordered_writers_and_projected_cells_for_every_occurrence() -> Result<()> {
    use TypeSpec::{Float, Nullable, Str};
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        "external a:{x:int note:str?} external b:{x:float}
         let aba=[...a,...b,...a] let aab=[...a,...a,...b]
         let alias=a let unchanged=[...alias,...b,...a]",
    );
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let table = |name| &c.names.tables[&format!("main.tlane:{name}")];
    assert_ne!(table("aba").row, table("aab").row);
    assert_eq!(table("aba").row, table("unchanged").row);
    let schema = [Field::new("x", Float), Field::new("note", Nullable(Box::new(Str)))];
    for (name, writers) in [("aba", ["a", "b", "a"]), ("aab", ["a", "a", "b"])] {
        let t = table(name);
        let op = &c.graph.nodes[&t.row.node];
        assert!(matches!(op.kind, OpKind::Union));
        assert_eq!(t.schema, schema);
        let mut expected = Map::new();
        for (i, writer) in writers.into_iter().enumerate() {
            let from = table(writer);
            expected.insert(i.to_string(), from.row.clone());
            expected.insert(format!("{i}.0"), from.columns["x"].clone());
            if writer == "a" {
                expected.insert(format!("{i}.1"), from.columns["note"].clone());
            }
        }
        assert_eq!(op.inputs, expected);
    }
    Ok(())
}

#[test]
fn numeric_widening_preserves_the_nullable_layer_in_either_writer_order() -> Result<()> {
    use TypeSpec::{Float, List, Nullable};
    for (left, right, expected) in [
        ("int?", "float", Nullable(Box::new(Float))),
        ("list[int?]", "list[float]", List(Box::new(Nullable(Box::new(Float))))),
        ("list[int]?", "list[float]", Nullable(Box::new(List(Box::new(Float))))),
    ] {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "main.tlane",
            format!(
                "external a:{{x:{left}}} external b:{{x:{right}}}
             let ab=[...a,...b] let ba=[...b,...a]"
            ),
        );
        let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
        for name in ["main.tlane:ab", "main.tlane:ba"] {
            assert_eq!(c.names.tables[name].schema, [Field::new("x", expected.clone())]);
        }
    }
    Ok(())
}

#[test]
fn spread_rejects_missing_required_cells_and_incompatible_types() {
    for right in ["y:int", "x:str", "x:bool?", "x:list[int]", "x:int note:str"] {
        let mut repo = InMemoryVfs::default();
        repo.add("main.tlane", format!("external a:{{x:int}} external b:{{{right}}} let ab=[...a,...b]"));
        assert!(Frontend::new(fixtures::no_sql).compile(&repo).is_err(), "{right}");
    }
}

#[test]
fn glob_spread_selects_exactly_the_matching_writers_then_the_explicit_one() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        r#"import "models/*.tlane" as models
             let all_rows=[...models.*.metrics,...models.one.metrics]"#,
    );
    for path in ["models/one.tlane", "models/two.tlane", "other/three.tlane"] {
        repo.add(path, "external metrics:{x:int} external unused:{x:str}");
    }
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let merged = &c.names.tables["main.tlane:all_rows"];
    let inputs = &c.graph.nodes[&merged.row.node].inputs;
    let one = &c.names.tables["models/one.tlane:metrics"];
    let two = &c.names.tables["models/two.tlane:metrics"];
    assert_eq!(inputs.len(), 6);
    assert_eq!(Set::from([&inputs["0"], &inputs["1"]]), Set::from([&one.row, &two.row]));
    assert_eq!(inputs["2"], one.row);
    for i in 0..3 {
        assert_eq!(inputs[&format!("{i}.0")], inputs[&i.to_string()].at(0));
    }
    Ok(())
}

#[test]
fn historical_aliases_keep_every_source_name_for_their_own_revision() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        r#"external entries:{x:int} let copied=entries
             let old=entries@"refs/tags/v1" let prior=copied@"refs/tags/v1"
             let next=entries@v2 let file:int=jsonl("seed.jsonl")"#,
    );
    let mut frontend = Frontend::new(fixtures::no_sql);
    let c = frontend.compile(&repo)?;
    assert_eq!(c.names.historical, frontend.check(&repo)?.compilation.unwrap().names.historical);
    let source = &c.names.tables["main.tlane:entries"].row;
    let old = &c.names.tables["main.tlane:old"].row;
    let prior = &c.names.tables["main.tlane:prior"].row;
    let file = &c.names.tables["main.tlane:file"].row;
    assert_eq!(source, &c.names.tables["main.tlane:copied"].row);
    assert_ne!(old, prior, "today's aliases may have different histories");
    assert_ne!(old, &c.names.tables["main.tlane:next"].row);
    assert!(matches!(c.graph.nodes[&source.node].kind, OpKind::Input(InputSpec::Editable)));
    for (input, name) in [(old, "entries"), (prior, "copied")] {
        let kind = &c.graph.nodes[&input.node].kind;
        let OpKind::Input(InputSpec::Version { source: actual, reference }) = kind else { panic!() };
        assert_eq!(*actual, source.target());
        assert_eq!(reference, "refs/tags/v1");
        assert_eq!(c.names.historical[&input.node], Set::from([format!("main.tlane:{name}")]));
    }
    let OpKind::Input(InputSpec::External { format, uri }) = &c.graph.nodes[&file.node].kind else {
        panic!()
    };
    assert_eq!((format.as_str(), uri.as_str()), ("jsonl", "seed.jsonl"));
    Ok(())
}

#[test]
fn archived_extensions_preserve_producers_ports_and_column_ordinals() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", "def pair(x: int) -> tuple[int, int]: return (x + 1, x + 2)");
    repo.add(
        "main.tlane",
        r#"
        from "ops.py" import pair
        external rows: {id:int label:str}
        let current=rows extend { (a,b)=pair(current.id) }
        let prior=current@main
    "#,
    );
    let mut frontend = Frontend::new(fixtures::no_sql);
    for c in [frontend.compile(&repo)?, frontend.check(&repo)?.compilation.unwrap()] {
        let current = &c.names.tables["main.tlane:current"];
        let prior = &c.names.tables["main.tlane:prior"];
        assert_eq!(current.schema, prior.schema);
        assert_eq!(prior.columns["label"], prior.row.at(1));
        assert_ne!(prior.columns["a"].node, prior.row.node, "lost extension producer");
        assert_ne!(prior.columns["b"].node, prior.columns["a"].node, "lost tuple ports");
        for (name, path) in [("id", "current"), ("a", "current.a"), ("b", "current.b")] {
            let input = &prior.columns[name];
            let node = &c.graph.nodes[&input.node];
            let OpKind::Input(InputSpec::Version { source, reference }) = &node.kind else {
                panic!("missing historical input for {name}");
            };
            assert_eq!(reference, "main");
            assert_eq!(*source, current.columns[name].target());
            assert_eq!(
                node.outputs[""],
                c.graph.nodes[&source.node].outputs[source.port.as_deref().unwrap_or("")]
            );
            assert_eq!(c.names.historical[&input.node], Set::from([format!("main.tlane:{path}")]));
            assert_eq!(input.column, current.columns[name].column);
        }
    }
    Ok(())
}

#[test]
fn shared_and_individual_selections_precede_reconciliation() -> Result<()> {
    use TypeSpec::{Float, Nullable, Str};
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        "external a:{id:int? text:str c:int payload:int}
         external b:{text:str payload:bool id:float}
         let shared=[...a omit {c},...b] pick {id,text}
         let individual=[...a pick {id,text},...b pick {text,id}]",
    );
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let table = |name| &c.names.tables[&format!("main.tlane:{name}")];
    let out = table("shared");
    assert_eq!(out.schema, [Field::new("id", Nullable(Box::new(Float))), Field::new("text", Str)]);
    assert_eq!(out.row, table("individual").row);
    let node = &c.graph.nodes[&out.row.node];
    assert_eq!(node.op_hash, tl_core::digest("union", ["v2"]));
    assert_eq!(
        node.inputs,
        Map::from([
            ("0".into(), table("a").row.clone()),
            ("0.0".into(), table("a").row.at(0)),
            ("0.1".into(), table("a").row.at(1)),
            ("1".into(), table("b").row.clone()),
            ("1.0".into(), table("b").row.at(2)),
            ("1.1".into(), table("b").row.at(0)),
        ])
    );
    Ok(())
}

#[test]
fn omitted_nullable_fields_leave_slot_gaps_and_later_nullable_fields_append() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        "external a:{id:int note:str? flag:bool}
         external b:{note:str flag:bool id:int}
         external c:{extra:int? note:str? id:int flag:bool}
         let out=[...a,...b omit {note},...c,...a]",
    );
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let table = |name| &c.names.tables[&format!("main.tlane:{name}")];
    let out = table("out");
    let names = out.schema.iter().map(|f| f.name.as_str()).collect::<Vec<_>>();
    assert_eq!(names, ["id", "note", "flag", "extra"]);
    let inputs = &c.graph.nodes[&out.row.node].inputs;
    assert!(!inputs.contains_key("1.1"));
    assert_eq!(inputs["1.0"], table("b").row.at(2));
    assert_eq!(inputs["1.2"], table("b").row.at(1));
    assert_eq!(inputs["2.3"], table("c").row.at(0));
    for i in [0, 3] {
        assert_eq!(inputs[&i.to_string()], table("a").row);
        assert_eq!(inputs[&format!("{i}.2")], table("a").row.at(2));
        assert!(!inputs.contains_key(&format!("{i}.3")));
    }
    Ok(())
}

#[test]
fn each_glob_match_and_explicit_repeat_receive_both_selectors() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        r#"import "models/*.tlane" as models
           let merged=[...models.*.rows omit {debug},...models.one.rows omit {debug}] pick {id,text}"#,
    );
    repo.add("models/one.tlane", "external rows:{id:int debug:str text:str side:int}");
    repo.add("models/two.tlane", "external rows:{text:str debug:bool id:int side:str}");
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let merged = &c.names.tables["main.tlane:merged"];
    let inputs = &c.graph.nodes[&merged.row.node].inputs;
    assert_eq!(inputs.len(), 9);
    for (i, (writer, id, text)) in [("one", 0, 2), ("two", 2, 0), ("one", 0, 2)].into_iter().enumerate() {
        let row = &c.names.tables[&format!("models/{writer}.tlane:rows")].row;
        assert_eq!(&inputs[&i.to_string()], row);
        assert_eq!(inputs[&format!("{i}.0")], row.at(id));
        assert_eq!(inputs[&format!("{i}.1")], row.at(text));
    }
    Ok(())
}

#[test]
fn shared_selectors_must_apply_to_each_writer_after_its_own_selection() {
    for spread in [
        "[...a omit {text},...b] pick {id,text}",
        "[...a,...b] omit {extra}",
        "[...a,...b pick {missing}] pick {id}",
    ] {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "main.tlane",
            format!(
                "external a:{{id:int text:str? extra:int?}} external b:{{id:int text:str?}} let out={spread}"
            ),
        );
        assert!(Frontend::new(fixtures::no_sql).compile(&repo).is_err(), "{spread}");
    }
}

#[test]
fn projections_keep_computed_producers_and_respect_temporary_columns() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", "def inc(x:int)->int: return x+1");
    repo.add(
        "main.tlane",
        r#"
        from "ops.py" import inc
        external a:{id:int raw:int}
        let left=a extend { label=inc(left.raw) temp shadow=inc(left.id) }
        let stored=[...left] omit {raw}
        temp let transient=[...left] omit {raw}
        temp let reordered=[...left pick {shadow,label,id}]
    "#,
    );
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let table = |name| &c.names.tables[&format!("main.tlane:{name}")];
    for (name, width) in [("stored", 2), ("transient", 3)] {
        let out = table(name);
        let op = &c.graph.nodes[&out.row.node];
        assert_eq!(out.schema.len(), width);
        assert_eq!(op.inputs.len(), width + 1);
        assert_eq!(op.inputs["0"], table("a").row);
        assert_eq!(op.inputs["0.0"], table("a").columns["id"]);
        for field in &out.schema {
            let slot = out.columns[&field.name].column.unwrap();
            assert_eq!(op.inputs[&format!("0.{slot}")], table("left").columns[&field.name]);
        }
        assert_eq!(op.op_hash, tl_core::digest("union", ["v2"]));
        if name == "transient" {
            assert_eq!(out.row, table("reordered").row);
            assert_eq!(out.columns, table("reordered").columns);
            assert_eq!(out.schema[2].name, "shadow");
            assert_eq!(table("reordered").schema[0].name, "shadow");
        }
    }
    Ok(())
}

#[test]
fn direct_bindings_use_ordinal_union_identity_and_contextual_names() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        "external pick:{pick:int omit:str} external omit:{pick:int omit:str}
         let ordinary=[...pick,...omit]
         let selected=[...pick pick {pick,omit},...omit] pick {pick,omit}",
    );
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let out = &c.names.tables["main.tlane:selected"];
    assert_eq!(out.row, c.names.tables["main.tlane:ordinary"].row);
    assert_eq!(c.graph.nodes[&out.row.node].op_hash, tl_core::digest("union", ["v2"]));
    Ok(())
}

#[test]
fn view_order_changes_neither_union_lineage_nor_downstream_projection() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", "def inc(x:int)->int: return x+1");
    repo.add(
        "main.tlane",
        r#"
        from "ops.py" import inc
        external a:{id:int text:str}
        external b:{id:int text:str}
        let plain=[...a,...b,...a]
        let shared=[...a,...b,...a] pick {text,id}
        let manual=[...a pick {text,id},...b,...a pick {id,text}]
        let alias=a pick {text,id}
        let separate=[...alias,...b,...alias]
        let other=[...b,...a,...a] pick {text,id}
        let first=inc(plain.id)
        let second=inc(shared.id)
        "#,
    );
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let table = |name| &c.names.tables[&format!("main.tlane:{name}")];
    let plain = table("plain");
    assert_eq!(plain.schema[0].name, "id");
    for name in ["shared", "manual", "separate"] {
        let view = table(name);
        assert_eq!(view.row, plain.row);
        assert_eq!(view.columns, plain.columns);
        assert_eq!(view.columns["id"], plain.row.at(0));
        assert_eq!(view.columns["text"], plain.row.at(1));
        assert_eq!(view.schema[0].name, "text");
    }
    assert_eq!(table("first").row, table("second").row);
    assert_ne!(table("other").row, plain.row, "writer order remains observable");
    Ok(())
}

#[test]
fn later_writers_assign_new_nullable_slots_in_physical_order() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        "external a:{id:int} external b:{score:float? note:str? id:int}
         let plain=[...a,...b] let reordered=[...a,...b pick {id,note,score}]",
    );
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let original = &c.names.tables["main.tlane:plain"];
    let view = &c.names.tables["main.tlane:reordered"];
    assert_eq!(view.row, original.row);
    assert_eq!(view.columns, original.columns);
    assert_eq!(view.schema[1].name, "note");
    assert_eq!(view.columns["note"], original.row.at(2));
    assert_eq!(view.columns["score"], original.row.at(1));
    Ok(())
}

#[test]
fn equal_physical_sources_with_swapped_labels_need_distinct_writer_mappings() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", "let a=[{x:1,y:2}] let b=[{y:1,x:2}] let ab=[...a,...b] let aa=[...a,...a]");
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let table = |name| &c.names.tables[&format!("main.tlane:{name}")];
    assert_eq!(table("a").row, table("b").row);
    assert_ne!(table("ab").row, table("aa").row);
    let inputs = &c.graph.nodes[&table("ab").row.node].inputs;
    assert_eq!(inputs["1.0"], table("b").row.at(1));
    assert_eq!(inputs["1.1"], table("b").row.at(0));
    Ok(())
}
