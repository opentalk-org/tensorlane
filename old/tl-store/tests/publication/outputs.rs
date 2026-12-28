use super::*;
use futures::stream;
use tl_catalog::{Completion, ResolvedTable};
use tl_core::Map;
use tl_graph::{
    CallSpec, ComputeShape, InputRef, InvocationScope, OpKind, OpNode, OutputDelivery, PersistMode, Runtime,
};
use tl_pack::{AssignedStreams, OutputFrame};
use tl_store::JobResult;
use tl_work::UnitReceipt;

fn operation(ports: &[&str], delivery: OutputDelivery) -> OpNode {
    let call = CallSpec { scope: InvocationScope::Row, output: delivery, ..Default::default() };
    OpNode {
        id: LineageId("expanded".into()),
        kind: OpKind::Compute {
            shape: ComputeShape::Expand1ToN,
            call: Box::new(call),
            runtime: Runtime::Python,
        },
        op_hash: "split".into(),
        persist: PersistMode::Stored,
        inputs: Map::from([("row".into(), InputRef { node: LineageId("t".into()), ..Default::default() })]),
        outputs: ports.iter().map(|p| (p.to_string(), schema())).collect(),
        actors: vec![],
        hints: Map::new(),
    }
}
fn emit(name: &str, parent: u64, values: &[i64]) -> OutputFrame {
    OutputFrame::Batch {
        group: None,
        port: name.into(),
        parent: Some(parent),
        batch: batch(values.to_vec(), values.to_vec()),
    }
}
fn end(scopes: u64) -> OutputFrame {
    OutputFrame::Closed { scopes }
}

async fn write(op: &OpNode, n: i64, frames: Vec<OutputFrame>, forge: bool) -> Result<Completion> {
    let (_dir, s) = store();
    let head = s.head("main")?;
    let unit = UnitKey::Chunk("all".into());
    let data: Vec<_> = (0..n).collect();
    let root = s.tables().ingest(&op.inputs["row"].node, &schema(), &batch(data.clone(), data)).await?;
    let input = ResolvedTable { ready: None, schema: schema(), root: Some(root) };
    s.begin_run(&head, &git("x"), None, Some(("plan", 0)))?;
    let (grant, access) = s.grant_job(&head, "x", op, &unit, |_| Some(&input), None)?;
    let mut ports = access.persist_outputs(unit.clone(), stream::iter(frames.into_iter().map(Ok))).await?;
    if let OpKind::Compute { call, .. } = &op.kind
        && call.output == OutputDelivery::List
        && ports.len() == 2
    {
        assert_eq!(ports["0"].offsets, ports["1"].offsets, "equal totals concealed mismatched parents");
    }
    let coverage = access.coverage(n as u64)?;
    if forge {
        ports.values_mut().next().unwrap().offsets = "forged".into();
    }
    let receipt = UnitReceipt {
        node: op.id.clone(),
        unit,
        execution: "x".into(),
        dependencies: "parents".into(),
        attempt: 1,
        coverage,
        ports,
    };
    assert!(receipt.matches(op, 1));
    let JobResult::Complete(proof, changes) = s.seal_job(op, grant, None, |_| Ok(receipt))? else {
        panic!("incomplete output")
    };
    assert!(changes.is_empty());
    assert!(proof.matches(op));
    Ok(*proof)
}

/// Selection receipts count freshly emitted occurrences, while only a
/// complete parent sequence may be sealed or subscribed to as a table.
#[tokio::test]
async fn selected_expansion_seals_only_the_full_parent_domain() -> Result<()> {
    use tl_store::{JobAccess, JobBase};

    let (_dir, s) = store();
    let head = s.head("main")?;
    let mut op = operation(&[""], OutputDelivery::List);
    op.outputs.get_mut("").unwrap()[0].key = false;
    let input = |root| ResolvedTable { schema: schema(), root: Some(root), ready: None };
    let parent = &op.inputs["row"].node;
    let one = input(s.tables().ingest(parent, &schema(), &batch(vec![1], vec![11])).await?);
    let all = input(s.tables().ingest(parent, &schema(), &batch(vec![1, 2, 3], vec![11, 12, 13])).await?);
    let key = UnitKey::Chunk("0000000000000000".into());
    let claim = |coverage, ports| UnitReceipt {
        node: op.id.clone(),
        unit: key.clone(),
        execution: "expanded".into(),
        dependencies: "parents".into(),
        attempt: 1,
        coverage,
        ports,
    };
    s.begin_run(&head, &git("first"), None, Some(("plan", 0)))?;
    let (grant, access) = s.grant_job(&head, "first", &op, &key, |_| Some(&one), None)?;
    let rows = stream::iter([Ok(emit("", 0, &[1, 2])), Ok(end(1))]);
    let ports = access.persist_outputs(key.clone(), rows).await?;
    let JobResult::Complete(first, _) =
        s.seal_job(&op, grant, None, |_| Ok(claim(access.coverage(1)?, ports)))?
    else {
        panic!("missing initial parent")
    };
    for (run, positions) in [
        ("suffix", vec![1]),
        ("gap", vec![2]),
        ("short", vec![1, 2]),
        ("duplicate", vec![1, 2]),
        ("relay", vec![1, 2]),
        ("valid", vec![1, 2]),
    ] {
        s.begin_run(&head, &git(run), None, Some(("plan", 0)))?;
        let index = s.index_changes([(key.clone(), positions)])?;
        let step = s.tables().map_step(&index, None, 1)?;
        let base = JobBase::Selected(Box::new(step), &first);
        let (grant, mut edit) = s.grant_job(&head, run, &op, &key, |_| Some(&all), Some(base))?;
        if run == "relay" {
            let mut consumer = op.clone();
            consumer.id = LineageId("new-child".into());
            consumer.inputs.get_mut("row").unwrap().node = op.id.clone();
            assert!(consumer.pulls_from(std::slice::from_ref(&op.id)));
            let peers = JobAccess::subscribe(&mut [(&mut edit, &grant)], &[&consumer], false);
            assert!(matches!(peers, Err(Error::PlanStale)), "issued a selected-only stream");
            continue;
        }
        let mut frames = vec![emit("", 0, &[])];
        let scopes = if matches!(run, "duplicate" | "valid") {
            frames.push(emit("", 1, &[7]));
            if run == "duplicate" {
                frames.push(emit("", 1, &[]));
            }
            2
        } else {
            1
        };
        frames.push(end(scopes));
        let result = edit.persist_outputs(key.clone(), stream::iter(frames.into_iter().map(Ok))).await;
        if run != "valid" {
            assert!(result.is_err(), "published invalid parent sequence {run}");
            continue;
        }
        let ports = result?;
        assert_eq!(ports[""].rows, 1, "included reused children in assigned work");
        let coverage = edit.coverage(2)?;
        assert_eq!(coverage.scopes, 2);
        let JobResult::Complete(done, _) = s.seal_job(&op, grant, None, |_| Ok(claim(coverage, ports)))?
        else {
            panic!("missing replacement")
        };
        assert_eq!(done.coverage.scopes, 3, "missing a previously sealed parent");
        assert_eq!(done.ports[""].rows, 3, "lost previous children");
    }
    Ok(())
}

#[tokio::test]
async fn physical_frames_do_not_change_parent_coverage() -> Result<()> {
    let op = operation(&[""], OutputDelivery::Iterator);
    let a =
        write(&op, 3, vec![emit("", 0, &[2, 4]), emit("", 1, &[]), emit("", 2, &[6]), end(3)], false).await?;
    let b = write(
        &op,
        3,
        vec![emit("", 0, &[2]), emit("", 0, &[4]), emit("", 1, &[]), emit("", 2, &[6]), end(3)],
        false,
    )
    .await?;
    let c =
        write(&op, 3, vec![emit("", 0, &[2]), emit("", 1, &[4]), emit("", 2, &[6]), end(3)], false).await?;
    assert_eq!(a.ports[""].rows, 3);
    assert_eq!(a.execution, b.execution);
    assert_ne!(a.coverage.order, c.coverage.order, "same values assigned to different parents");
    assert_ne!(a.execution, c.execution);
    Ok(())
}

#[tokio::test]
async fn no_terminal_gap_duplicate_or_late_leg_can_seal() {
    let op = operation(&[""], OutputDelivery::List);
    for frames in [
        vec![emit("", 0, &[])],
        vec![emit("", 1, &[]), end(1)],
        vec![emit("", 0, &[]), end(0)],
        vec![emit("", 0, &[]), emit("", 0, &[]), end(1)],
        vec![emit("", 0, &[]), end(1), emit("", 0, &[2])],
        vec![end(1)],
        vec![emit("unknown", 0, &[1]), end(1)],
    ] {
        assert!(write(&op, 1, frames, false).await.is_err(), "incomplete output was accepted");
    }
    assert!(
        write(&op, 1, vec![emit("", 0, &[2]), end(1)], true).await.is_err(),
        "forged offsets were accepted"
    );
}

#[tokio::test]
async fn tuple_lengths_are_checked_within_each_parent() {
    let op = operation(&["0", "1"], OutputDelivery::List);
    let frames = vec![emit("0", 0, &[8]), emit("1", 0, &[]), emit("0", 1, &[]), emit("1", 1, &[3]), end(2)];
    assert!(write(&op, 2, frames, false).await.is_err(), "equal totals concealed mismatched parents");
}

#[tokio::test]
async fn empty_legs_are_distinct_from_lost_legs() -> Result<()> {
    let op = operation(&["0", "1"], OutputDelivery::Independent);
    assert!(
        write(&op, 1, vec![emit("0", 0, &[8]), end(1)], false).await.is_err(),
        "missing second leg accepted"
    );
    let proof = write(&op, 1, vec![emit("0", 0, &[8]), emit("1", 0, &[]), end(1)], false).await?;
    assert_eq!(proof.ports["0"].rows, 1);
    assert_eq!(proof.ports["1"].rows, 0);
    assert_eq!(proof.coverage.completed, 1);
    assert_eq!(write(&op, 0, vec![end(0)], false).await?.coverage.completed, 0);
    Ok(())
}

#[tokio::test]
async fn cross_port_route_order_survives_binning() -> Result<()> {
    let op = operation(&["A", "B"], OutputDelivery::Iterator);
    let a = write(&op, 1, vec![emit("A", 0, &[5]), emit("B", 0, &[4]), emit("A", 0, &[7]), end(1)], false)
        .await?;
    let b = write(&op, 1, vec![emit("A", 0, &[5, 7]), emit("B", 0, &[4]), end(1)], false).await?;
    assert_ne!(a.coverage.routes, b.coverage.routes, "lost original route order");
    assert_eq!(a.coverage.order, b.coverage.order, "per-port offsets changed");
    assert_ne!(a.execution, b.execution);
    Ok(())
}

#[tokio::test]
async fn duplicate_keys_rejected_across_frames_but_reusable_across_parents() -> Result<()> {
    let mut op = operation(&[""], OutputDelivery::Iterator);
    if let OpKind::Compute { call, .. } = &mut op.kind {
        call.key = vec!["id".into()];
    }
    // A table primary key is global. @key alone is unique only within a parent.
    let both = vec![emit("", 0, &[1, 2]), emit("", 1, &[1]), end(2)];
    assert!(
        matches!(write(&op,2,both,false).await,Err(e) if e.to_string().contains("duplicate primary key"))
    );
    op.outputs.get_mut("").unwrap()[0].key = false;
    let bad = vec![emit("", 0, &[1, 2]), emit("", 0, &[1]), end(1)];
    assert!(write(&op, 1, bad, false).await.is_err(), "accepted a late duplicate");
    let ok = vec![emit("", 0, &[1, 2]), emit("", 1, &[1]), end(2)];
    assert_eq!(write(&op, 2, ok, false).await?.ports[""].rows, 3);
    Ok(())
}

#[tokio::test]
async fn refresh_requires_complete_port_masks_and_seals_the_clean_parent_ranges() -> Result<()> {
    use futures::StreamExt;
    use tl_store::JobBase;
    use tl_work::SliceAction;
    let (_dir, s) = store();
    let mut op = operation(&["0", "1"], OutputDelivery::Independent);
    for fields in op.outputs.values_mut() {
        fields[0].key = false;
    }
    let unit = UnitKey::Chunk("all".into());
    let root = s.tables().ingest(&op.inputs["row"].node, &schema(), &batch(vec![3, 4], vec![8, 9])).await?;
    let input = ResolvedTable { ready: None, schema: schema(), root: Some(root) };
    let source = source(&s).await?;
    let head = s.head("main")?;
    let receipt = |run: &str, coverage, ports| UnitReceipt {
        node: op.id.clone(),
        unit: unit.clone(),
        execution: run.into(),
        dependencies: "parents".into(),
        attempt: 1,
        coverage,
        ports,
    };
    let frames = |frames: Vec<OutputFrame>| stream::iter(frames.into_iter().map(Ok));
    let legs = || vec![emit("0", 0, &[2, 4]), emit("1", 0, &[3])];
    let mut before = legs();
    before.extend([emit("0", 1, &[5]), emit("1", 1, &[]), end(2)]);
    s.begin_run(&head, &git("base"), None, Some(("plan", 0)))?;
    let (grant, writer) = s.grant_job(&head, "base", &op, &unit, |_| Some(&input), None)?;
    let ports = writer.persist_outputs(unit.clone(), frames(before)).await?;
    let sealed = receipt("base", writer.coverage(2)?, ports);
    let JobResult::Complete(base, _) = s.seal_job(&op, grant, None, |_| Ok(sealed))? else { panic!() };
    let table = "x.tlane:lookup";
    let filter = format!(r#"_pos >= 0 AND EXISTS (SELECT v FROM "{table}")"#);
    let row = InputRef { node: source, ..Default::default() };
    let visible = tl_graph::PortRef {
        columns: Map::from([("v".into(), row.at(1))]),
        row,
        schema: vec![schema()[1].clone()],
        ..Default::default()
    };
    let queries = tl_assign::Predicates {
        alias: "__target".into(),
        inputs: Map::from([(filter.clone(), Map::from([(table.into(), visible)]))]),
    };
    let actions = [
        SliceAction::Port { fields: Map::new(), port: "0".into(), predicate: filter, undo: false },
        SliceAction::Port { fields: Map::new(), port: "1".into(), predicate: "_pos = 0".into(), undo: true },
    ];
    s.begin_run(&head, &git("replace"), head.expected.clone(), Some(("plan", 0)))?;
    let (grant, mut writer) = s.grant_job(
        &head,
        "replace",
        &op,
        &unit,
        |_| Some(&input),
        Some(JobBase::Refresh(&base, &actions, &queries)),
    )?;
    assert!(writer.selection_input(&actions, "outside").is_err());
    assert!(writer.selection_input(&actions[1..], "1").is_err());
    let input = writer.selection_input(&actions, "0")?;
    assert!(writer.selection_input(&actions, "1")?.subquery.is_none());
    let queries = input.subquery.ok_or(Error::PlanStale)?;
    let source = &queries.sources[table];
    let request = |projection: &[usize]| {
        (queries.read)(Scan { root: &source.root, schema: &source.sources[0].1, projection })
    };
    let requests = s.traffic().requests;
    assert!(matches!(request(&[0]).try_next().await, Err(Error::PermissionDenied(_))));
    assert_eq!(requests, s.traffic().requests);
    assert_eq!(request(&[1]).try_next().await?.unwrap().num_rows(), 2);
    let mut held = request(&[1]);
    let (fields, mut positions) = (input.fields, input.frames);
    assert_eq!(fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["_pos"]);
    assert_eq!(positions.try_next().await?.unwrap().num_columns(), 1);
    let decisions = |left, right| {
        Map::from([
            ("0".into(), stream::iter([Ok(left)]).boxed()),
            ("1".into(), stream::iter([Ok(right)]).boxed()),
        ])
    };
    for (a, b) in [
        (vec![1, 1], vec![2]),
        (vec![1, 1, 1, 0], vec![2]),
        (vec![1, 2, 1], vec![2]),
        (vec![1, 1, 1], vec![3]),
    ] {
        assert!(writer.select(decisions(a, b)).await.is_err());
        assert!(writer.input("row", &unit).is_err(), "an unresolved filter exposed the driver");
    }
    assert!(writer.persist_outputs(unit.clone(), frames(vec![end(0)])).await.is_err());
    let change = writer.select(decisions(vec![1, 1, 1], vec![2])).await?;
    assert_eq!(change.rows, 1);
    let changed = vec![emit("0", 0, &[]), emit("1", 0, &[6, 7]), end(1)];
    let ports = writer.persist_outputs(unit.clone(), frames(changed)).await?;
    assert_eq!((ports["0"].rows, ports["1"].rows), (0, 2));
    let selected = receipt("replace", writer.coverage(1)?, ports);
    assert!(selected.matches(&op, 1));
    let JobResult::Complete(updated, _) = s.seal_job(&op, grant, None, |_| Ok(selected))? else { panic!() };
    assert!(matches!(held.try_next().await, Err(Error::PlanStale)));
    assert!(updated.overrides);
    let mut full = legs();
    full.extend([emit("0", 1, &[]), emit("1", 1, &[6, 7]), end(2)]);
    let expected = write(&op, 2, full, false).await?;
    assert_eq!(updated.ports, expected.ports);
    assert_eq!(updated.coverage.order, expected.coverage.order);
    assert_eq!(updated.coverage.scopes, expected.coverage.scopes);
    Ok(())
}
