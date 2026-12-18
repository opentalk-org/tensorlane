use super::*;
use futures::stream;
use tl_catalog::{Completion, ResolvedTable};
use tl_core::Map;
use tl_graph::{
    CallSpec, ComputeShape, InputRef, InvocationScope, OpKind, OpNode, OutputDelivery, PersistMode, Runtime,
};
use tl_store::{AssignedStreams, JobResult, OutputFrame};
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
    let root = s.ingest(&op.inputs["row"].node, &schema(), &batch(data.clone(), data)).await?;
    let input = ResolvedTable { schema: schema(), root: Some(root) };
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
    let JobResult::Complete(proof, changes) = s.seal_job(op, grant, |_| Ok(receipt))? else {
        panic!("incomplete output")
    };
    assert!(changes.is_empty());
    assert!(proof.matches(op));
    Ok(*proof)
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
