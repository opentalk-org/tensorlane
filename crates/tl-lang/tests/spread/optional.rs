use super::{Field, Frontend, InMemoryVfs, Map, OpKind, Result, TypeSpec, fixtures};
use tl_graph::{Compilation, PortRef, TypeSpec::*};

fn compile(source: &str) -> Result<Compilation> {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", source);
    Frontend::new(fixtures::no_sql).compile(&repo)
}

fn table<'a>(c: &'a Compilation, name: &str) -> &'a PortRef {
    &c.names.tables[&format!("main.tlane:{name}")]
}

fn optional(name: &str, ty: TypeSpec) -> Field {
    Field::new(name, Nullable(Box::new(ty)))
}

#[test]
fn shared_pick_places_late_fields_in_declared_order_and_keeps_source_ordinals() -> Result<()> {
    let c = compile(
        "external a:{key id:int noise:str text:str}
         external b:{aug:bool text:str id:int noise:float}
         let out=[...a,...b] pick {id,aug?,text}
         let other=[...a,...b] pick {text,id,aug?}
         let reverse=[...b,...a] pick {id,aug?,text}",
    )?;
    let out = table(&c, "out");
    let other = table(&c, "other");
    let reverse = table(&c, "reverse");
    let id = Field::new("id", Int);
    let text = Field::new("text", Str);
    let aug = optional("aug", Bool);
    assert_eq!(out.schema, [id.clone(), aug.clone(), text.clone()]);
    assert_eq!(reverse.schema, out.schema);
    assert_ne!(reverse.row, out.row);
    assert_eq!(other.schema, [text, id, aug]);
    assert_eq!(out.row, other.row);
    assert_eq!(out.columns, other.columns);
    let a = &table(&c, "a").row;
    let b = &table(&c, "b").row;
    let op = &c.graph.nodes[&out.row.node];
    assert!(matches!(op.kind, OpKind::Union));
    let restored: tl_graph::OpNode = serde_json::from_slice(&serde_json::to_vec(op).unwrap()).unwrap();
    assert_eq!(restored.outputs, op.outputs);
    assert_eq!(restored.inputs, op.inputs);
    assert_eq!(out.columns["id"], out.row.at(0));
    assert_eq!(out.columns["text"], out.row.at(1));
    assert_eq!(out.columns["aug"], out.row.at(2));
    assert_eq!(
        op.inputs,
        Map::from([
            ("0".into(), a.clone()),
            ("0.0".into(), a.at(0)),
            ("0.1".into(), a.at(2)),
            ("1".into(), b.clone()),
            ("1.0".into(), b.at(2)),
            ("1.1".into(), b.at(1)),
            ("1.2".into(), b.at(0)),
        ])
    );
    Ok(())
}

#[test]
fn optional_only_pick_preserves_every_row_domain_even_without_projected_cells() -> Result<()> {
    let c = compile(
        "external a:{ignored:str} external b:{aug:int} external c:{text:str}
         let out=[...a,...b,...c,...a] pick {text?,aug?}
         let swapped=[...a,...b,...c,...a] pick {aug?,text?}",
    )?;
    let out = table(&c, "out");
    assert_eq!(out.schema, [optional("text", Str), optional("aug", Int)]);
    assert_eq!(out.row, table(&c, "swapped").row);
    assert_eq!(out.columns, table(&c, "swapped").columns);
    let a = &table(&c, "a").row;
    let b = &table(&c, "b").row;
    let third = &table(&c, "c").row;
    assert_eq!(
        c.graph.nodes[&out.row.node].inputs,
        Map::from([
            ("0".into(), a.clone()),
            ("1".into(), b.clone()),
            ("1.0".into(), b.at(0)),
            ("2".into(), third.clone()),
            ("2.1".into(), third.at(0)),
            ("3".into(), a.clone()),
        ])
    );
    Ok(())
}

#[test]
fn optional_widening_wraps_each_value_once_and_preserves_nested_nullability() -> Result<()> {
    for writers in ["...a,...b,...c", "...b,...c,...a", "...c,...a,...b"] {
        let c = compile(&format!(
            "external a:{{id:int x:int ys:list[int?]}}
             external b:{{id:int}}
             external c:{{id:int x:float? ys:list[float]}}
             let out=[{writers}] pick {{x?,id,ys?}}"
        ))?;
        assert_eq!(
            table(&c, "out").schema,
            [
                optional("x", Float),
                Field::new("id", Int),
                optional("ys", List(Box::new(Nullable(Box::new(Float))))),
            ],
            "{writers}"
        );
    }
    Ok(())
}

#[test]
fn shared_optional_field_respects_prior_omission_and_subsequent_pick() -> Result<()> {
    let c = compile(
        "external a:{id:int aug:str text:str} external b:{id:int aug:bool text:str}
         let out=[...a omit {aug},...b] pick {aug?,text,id} pick {id,aug?}
         let direct=[...a pick {id},...b] pick {id,aug?}
         let bound=out pick {aug}",
    )?;
    let out = table(&c, "out");
    assert_eq!(out.schema, [Field::new("id", Int), optional("aug", Bool)]);
    assert_eq!(out.row, table(&c, "direct").row);
    let inputs = &c.graph.nodes[&out.row.node].inputs;
    assert_eq!(inputs.len(), 5);
    assert!(!inputs.contains_key("0.1"));
    assert_eq!(inputs["1.1"], table(&c, "b").row.at(1));
    let bound = table(&c, "bound");
    assert_eq!(bound.schema, [optional("aug", Bool)]);
    assert_eq!(bound.row, out.row);
    assert_eq!(bound.columns["aug"], out.columns["aug"]);
    Ok(())
}

#[test]
fn glob_optional_pick_tracks_each_match_and_repeated_occurrence() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "main.tlane",
        r#"import "models/*.tlane" as m
           let out=[...m.*.rows omit {debug},...m.one.rows] pick {aug?,id}"#,
    );
    repo.add("models/one.tlane", "external rows:{debug:str id:int}");
    repo.add("models/two.tlane", "external rows:{aug:bool id:int debug:float}");
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let out = table(&c, "out");
    let one = &c.names.tables["models/one.tlane:rows"].row;
    let two = &c.names.tables["models/two.tlane:rows"].row;
    assert_eq!(out.schema, [optional("aug", Bool), Field::new("id", Int)]);
    assert_eq!(
        c.graph.nodes[&out.row.node].inputs,
        Map::from([
            ("0".into(), one.clone()),
            ("0.0".into(), one.at(1)),
            ("1".into(), two.clone()),
            ("1.0".into(), two.at(1)),
            ("1.1".into(), two.at(0)),
            ("2".into(), one.clone()),
            ("2.0".into(), one.at(1)),
        ])
    );
    Ok(())
}

#[test]
fn explicit_optional_fields_remain_nullable_when_all_writers_supply_values() -> Result<()> {
    let c = compile(
        "external a:{id:int aug:bool} external b:{aug:bool id:int}
         let strict=[...a,...b] pick {id,aug}
         let marked=[...a,...b] pick {id,aug?}
         let distinct=[...a,...b] pick {id?,aug}
         let reordered=[...a,...b] pick {aug?,id}",
    )?;
    let strict = table(&c, "strict");
    let marked = table(&c, "marked");
    let reordered = table(&c, "reordered");
    assert_ne!(strict.row, marked.row);
    assert_ne!(marked.row, table(&c, "distinct").row);
    assert_eq!(strict.schema[1], Field::new("aug", Bool));
    assert_eq!(marked.schema, [Field::new("id", Int), optional("aug", Bool)]);
    assert_eq!(reordered.schema, [optional("aug", Bool), Field::new("id", Int)]);
    assert_eq!(reordered.row, marked.row);
    assert_eq!(reordered.columns, marked.columns);
    let output = &c.graph.nodes[&marked.row.node].outputs[""];
    let slot = marked.columns["aug"].column.unwrap();
    assert_eq!(output[slot], optional("aug", Bool));
    Ok(())
}

#[test]
fn optional_and_strict_names_share_one_duplicate_check() {
    for names in ["id,id?", "id?,id", "id?,id?"] {
        let c = compile(&format!(
            "external a:{{id:int}} external b:{{id:int}} let out=[...a,...b] pick {{{names}}}"
        ));
        let error = c.unwrap_err().to_string();
        assert!(error.contains("duplicate") && error.contains("id"), "{names}: {error}");
    }
}

#[test]
fn a_marker_cannot_be_used_on_omit_individual_writers_or_bound_tables() {
    for expression in [
        "a pick {id,aug?}",
        "[...a pick {id,aug?},...b]",
        "[...a,...b] omit {aug?}",
        "combined pick {id,aug?}",
    ] {
        let c = compile(&format!(
            "external a:{{id:int aug:bool}} external b:{{id:int aug:bool}}
             let combined=[...a,...b] let out={expression}"
        ));
        assert!(c.is_err(), "{expression}");
    }
}

#[test]
fn each_projection_checks_current_visibility_and_supplied_types() {
    for (expression, field) in [
        ("[...a,...b] pick {id,typo?}", "typo"),
        ("[...a,...b] pick {id,typo?} pick {id}", "typo"),
        ("[...a,...b] pick {id,aug?} pick {id} pick {id,aug?}", "aug"),
        ("[...a,...b omit {aug}] pick {id,aug?}", "aug"),
        ("[...a,...b] pick {id} pick {id,aug?}", "aug"),
        ("[...a,...b] pick {id,aug?,other?}", "other"),
        ("[...a,...b] pick {id,aug?,label}", "label"),
        ("[...a,...b] pick {id,aug?,label?} pick {id,aug}", "aug"),
        ("[...a,...b,...c] pick {id,aug?}", "aug"),
    ] {
        let c = compile(&format!(
            "external a:{{id:int label:str?}}
             external b:{{id:int aug:bool}}
             external c:{{id:int aug:int}}
             let out={expression}"
        ));
        let error = c.unwrap_err().to_string();
        assert!(error.contains(field), "{expression}: {error}");
    }
}

#[test]
fn stored_spread_needs_a_visible_supplier_even_when_a_temp_column_matches() -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops.py", "def mark(x:int)->bool: return x>0");
    let source = r#"
        from "ops.py" import mark
        external a:{id:int}
        let private=a extend { temp aug=mark(a.id) }
        external plain:{id:int}
    "#;
    let expr = "let mixed=[...private,...plain] pick {id,aug?}";
    repo.add("main.tlane", format!("{source}{expr}"));
    let error = Frontend::new(fixtures::no_sql).compile(&repo).unwrap_err();
    assert!(error.to_string().contains("aug"), "{error}");
    repo.add("main.tlane", format!("{source}temp {expr}"));
    let c = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let mixed = table(&c, "mixed");
    assert_eq!(mixed.schema, [Field::new("id", Int), optional("aug", Bool)]);
    assert_eq!(c.graph.nodes[&mixed.row.node].inputs["0.1"], table(&c, "private").columns["aug"]);
    Ok(())
}

#[test]
fn existing_nullable_column_does_not_change_operation_identity() -> Result<()> {
    let c = compile(
        "external a:{id:int aug:bool?} external b:{id:int}
         let natural=[...a,...b]
         let explicit=[...a,...b] pick {aug?,id}",
    )?;
    assert_eq!(table(&c, "natural").row, table(&c, "explicit").row);
    assert_eq!(table(&c, "natural").columns, table(&c, "explicit").columns);
    Ok(())
}
