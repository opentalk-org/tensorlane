use super::*;
use tl_catalog::{ProbeResult, ProbeSpec};
use tl_core::Set;
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputRef, InvocationScope, OpKind, Projection, Runtime,
    TypeSpec,
};

fn records(rows: &[[&str; 4]]) -> RecordBatch {
    let names = ["id", "region", "team", "score"];
    let cols: Vec<_> =
        names.into_iter().enumerate().map(|(i, name)| (name, rows.iter().map(|r| r[i]).collect())).collect();
    data(&cols)
}

async fn facts(store: &Store<Local>, id: &NodeId) -> Result<ProbeResult> {
    let reads = store.traffic().requests;
    let caller = Caller::unlimited("owner", store.store().clone());
    let nodes = Set::from([id.clone()]);
    let base = store.base(&caller, "main", None, None, &nodes).await?;
    let spec = ProbeSpec { nodes, binding: "changed rows".into(), ..Default::default() };
    let result = store.probe(&base, &spec).await?.0;
    assert_eq!(store.traffic().requests, reads);
    Ok(result)
}

async fn group_move(rows: &[[&str; 4]], positions: &[u64], expected: u64) -> Result<()> {
    let (_root, s) = catalog();
    let mut schema = ["id", "region", "team", "score"].map(|name| Field::new(name, TypeSpec::Str)).to_vec();
    schema[0].key = true;
    let id = tl_graph::LineageId("people".into());
    let initial = records(&[["1", "E", "red", "45"], ["2", "W", "blue", "52"], ["3", "S", "gold", "91"]]);
    let root = s.tables().ingest(&id, &schema, &initial).await?;
    s.history().put_source(&s.head("main")?, &id, &root)?;
    let mut call = CallSpec { scope: InvocationScope::Keyed { keys: 2 }, ..Default::default() };
    call.args.insert(
        "arg".into(),
        Arg::Input {
            domain: "group:0".into(),
            value: Projection::Slot("arg".into()),
            delivery: Delivery::List,
        },
    );
    let mut node = audio::op(
        "scores",
        OpKind::Compute { call: Box::new(call), shape: ComputeShape::Reduce, runtime: Runtime::Python },
    );
    let parent = InputRef { node: id.clone(), ..Default::default() };
    node.inputs.insert("arg".into(), parent.at(3));
    node.inputs.insert(CallSpec::group_slot("group:0", 0), parent.at(1));
    node.inputs.insert(CallSpec::group_slot("group:0", 1), parent.at(2));
    node.inputs.insert("group:0".into(), parent);
    node.id = tl_graph::lineage(&node.op_hash, &node.inputs);
    let output = data(&[("value", vec!["45", "52", "91"])]);
    let result = s.tables().ingest(&node.id, &node.outputs[""], &output).await?;
    s.seal(&node, &root.content, Map::from([(String::new(), result)]), 3)?;
    let before = s.traffic();
    s.edit(s.head("main")?, TargetPort { node: id.clone(), port: None }, Edit::Upsert(records(rows))).await?;
    let delta = facts(&s, &id).await?;
    let selection = &delta.changes[&id].selection;
    assert_eq!(s.positions(selection, 0, 0)?, positions, "selected an unchanged upsert position");
    let groups = &delta.buckets[&id][&vec![1, 2]];
    assert_eq!(groups.units, expected, "invalidated a composite key never present before or after this edit");
    assert_eq!(s.traffic().gets - before.gets, 1, "reread columns while changing one block");
    assert_eq!(s.traffic().puts - before.puts, 1, "wrote intermediate versions of one block");
    Ok(())
}

#[tokio::test]
async fn composite_updates_compare_only_initial_and_final_values() -> Result<()> {
    group_move(&[["1", "W", "blue", "45"]], &[0], 2).await
}

#[tokio::test]
async fn swapped_groups_do_not_create_cross_products() -> Result<()> {
    group_move(&[["2", "E", "red", "52"], ["1", "W", "blue", "45"]], &[0, 1], 2).await
}

#[tokio::test]
async fn mixed_upsert_excludes_identical_rows_and_groups() -> Result<()> {
    group_move(&[["1", "E", "red", "45"], ["3", "S", "gold", "92"]], &[2], 1).await
}

#[tokio::test]
async fn mixed_replacement_selects_only_changed_values() -> Result<()> {
    let (_root, s) = catalog();
    let (req, id, _) = audio::clips();
    initialize(&s, &req, &id).await?;
    let target = TargetPort { node: id.clone(), port: None };
    let old = input(&s, &id)?;
    let before = s.traffic();
    s.edit(
        s.head("main")?,
        target,
        Edit::Replace {
            block: 0,
            column: 1,
            positions: vec![0, 2],
            values: data(&[("label", vec!["x", "z"])]),
        },
    )
    .await?;
    let result = facts(&s, &id).await?;
    let selection = &result.changes[&id].selection;
    assert_eq!(s.positions(selection, 0, 0)?, vec![2], "selected unchanged replacement");
    assert_eq!(s.traffic().gets - before.gets, 1);
    assert_eq!(s.traffic().puts - before.puts, 1);
    let new = input(&s, &id)?;
    assert_eq!(new.domain, old.domain);
    assert_eq!(new.columns[0], old.columns[0]);
    assert_ne!(new.columns[1], old.columns[1]);
    Ok(())
}

#[tokio::test]
async fn disjoint_column_edits_reach_only_the_consumers_own_positions() -> Result<()> {
    let (_root, s) = catalog();
    let (mut req, id, op) = audio::clips();
    let mut key = Field::new("id", TypeSpec::Str);
    key.key = true;
    req.graph.nodes.get_mut(&id).unwrap().outputs.get_mut("").unwrap().push(key);
    let initial =
        data(&[("value", vec!["a", "b", "c"]), ("label", vec!["x", "y", "x"]), ("id", vec!["0", "1", "2"])]);
    let root = s.tables().ingest(&id, &req.graph.nodes[&id].outputs[""], &initial).await?;
    s.history().put_source(&s.head("main")?, &id, &root)?;
    let mut first = prepare(&s, &req).await?;
    finish(&s, &mut first, 0, &id, "b").await?;
    publish(&s, first, "initial").await?;
    let revised = data(&[("value", vec!["z", "a"]), ("label", vec!["x", "other"]), ("id", vec!["2", "0"])]);
    s.edit(s.head("main")?, TargetPort { node: id.clone(), port: None }, Edit::Upsert(revised)).await?;
    let facts = facts(&s, &id).await?;
    assert_eq!(s.positions(&facts.changes[&id].selection, 0, 0)?, [0, 2]);
    let after = prepare(&s, &req).await?;
    assert_eq!(after.stages.len(), 1);
    assert_eq!(after.stages[0].node_id, op);
    let tl_work::MaskSpec::Pages(mask) = &after.stages[0].mask else { panic!("missing projected mask") };
    assert_eq!(s.positions(mask, 0, 0)?, [2], "selected a label-only change for the value projection");
    Ok(())
}

#[tokio::test]
async fn two_fields_exclude_changes_to_a_third() -> Result<()> {
    let (_root, s) = catalog();
    let (mut req, id, first) = audio::clips();
    let mut key = Field::new("id", TypeSpec::Str);
    key.key = true;
    let schema = req.graph.nodes.get_mut(&id).unwrap().outputs.get_mut("").unwrap();
    schema.extend([Field::new("score", TypeSpec::Str), key]);
    let initial = data(&[
        ("value", vec!["a", "b", "c"]),
        ("label", vec!["x", "y", "x"]),
        ("score", vec!["3", "7", "4"]),
        ("id", vec!["0", "1", "2"]),
    ]);
    let root = s.tables().ingest(&id, schema, &initial).await?;
    s.history().put_source(&s.head("main")?, &id, &root)?;
    let mut node = req.graph.nodes.remove(&first).unwrap();
    let OpKind::Compute { call, .. } = &mut node.kind else { panic!() };
    call.args.insert(
        "pos:1".into(),
        Arg::Input { domain: "row".into(), value: Projection::Slot("pos:1".into()), delivery: Delivery::Row },
    );
    node.inputs.insert("pos:1".into(), node.inputs["row"].at(2));
    req.targets[0].node = req.graph.insert(node)?;
    let mut plan = prepare(&s, &req).await?;
    finish(&s, &mut plan, 0, &id, "b").await?;
    publish(&s, plan, "combined").await?;
    let revised = data(&[
        ("value", vec!["d", "b", "c"]),
        ("label", vec!["x", "y", "new"]),
        ("score", vec!["3", "9", "4"]),
        ("id", vec!["0", "1", "2"]),
    ]);
    s.edit(s.head("main")?, TargetPort { node: id, port: None }, Edit::Upsert(revised)).await?;
    let after = prepare(&s, &req).await?;
    let tl_work::MaskSpec::Pages(mask) = &after.stages[0].mask else { panic!("missing projected mask") };
    assert_eq!(s.positions(mask, 0, 0)?, [0, 1], "recomputed row changed only outside the two arguments");
    Ok(())
}

#[tokio::test]
async fn publishing_an_unaffected_sibling_preserves_sparse_work() -> Result<()> {
    let (_root, s) = catalog();
    let (mut req, id, first) = audio::clips();
    let mut other = req.graph.nodes[&first].clone();
    other.inputs.insert("pos:0".into(), other.inputs["row"].at(1));
    let second = req.graph.insert(other)?;
    req.targets.push(TargetPort { node: second.clone(), port: None });
    initialize(&s, &req, &id).await?;
    let mut both = prepare(&s, &req).await?;
    assert_eq!(both.stages.len(), 2);
    for i in 0..2 {
        finish(&s, &mut both, i, &id, "b").await?;
    }
    publish(&s, both, "both").await?;
    replace(&s, &id, 1, "new label").await?;
    req.targets.truncate(1);
    let unchanged = prepare(&s, &req).await?;
    assert!(unchanged.stages.is_empty());
    let before = s.traffic().requests;
    publish(&s, unchanged, "unaffected").await?;
    req.targets[0].node = second;
    let pending = prepare(&s, &req).await?;
    assert_eq!(pending.stages.len(), 1);
    let tl_work::MaskSpec::Pages(mask) = &pending.stages[0].mask else { panic!("sibling erased delta") };
    assert_eq!(s.positions(mask, 0, 0)?, [1]);
    assert_eq!(s.traffic().requests, before);
    Ok(())
}

async fn successive(edits: &[(usize, &str)], expected: &[u64]) -> Result<()> {
    let (_root, s) = catalog();
    let (req, id, _) = audio::clips();
    initialize(&s, &req, &id).await?;
    let mut both = prepare(&s, &req).await?;
    finish(&s, &mut both, 0, &id, "b").await?;
    publish(&s, both, "initial").await?;
    replace(&s, &id, 0, "change 1").await?;
    for &(row, value) in edits {
        s.edit(
            s.head("main")?,
            TargetPort { node: id.clone(), port: None },
            Edit::Replace {
                block: 0,
                column: 0,
                positions: vec![row as u64],
                values: data(&[("value", vec![value])]),
            },
        )
        .await?;
    }
    let pending = prepare(&s, &req).await?;
    let tl_work::MaskSpec::Pages(mask) = &pending.stages[0].mask else {
        panic!("lost previous sparse positions")
    };
    assert_eq!(s.positions(mask, 0, 0)?, expected);
    Ok(())
}
#[tokio::test]
async fn repeated_edit_retains_the_original_pending_change() -> Result<()> {
    successive(&[(1, "change 1")], &[1]).await
}
#[tokio::test]
async fn subsequent_edits_include_all_pending_changes() -> Result<()> {
    successive(&[(0, "change 2"), (0, "change 3")], &[0, 1]).await
}
