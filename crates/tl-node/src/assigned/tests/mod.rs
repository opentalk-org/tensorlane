mod tensor;
use super::*;
use crate::assignment;
use arrow_array::{ArrayRef, Int64Array};
use futures::{TryStreamExt, poll};
use tl_graph::{ComputeShape, Field, TypeSpec};
use tl_job::JobUpdate;
use tl_run::ArtifactId;
use tl_work::Coverage;

fn frame(value: i64) -> Emission {
    let a: ArrayRef = Arc::new(Int64Array::from(vec![value]));
    let batch = RecordBatch::try_from_iter([("value", a)]).unwrap();
    Emission { group: None, parent: None, port: None, batch }
}

#[tokio::test]
async fn explicit_eof_or_loss_with_and_without_prefix() -> Result<()> {
    let schema = vec![Field::new("value", TypeSpec::Int)];
    for prefix in [false, true] {
        for complete in [false, true] {
            let (mut output, frames) = pipe(&schema);
            let mut frames = std::pin::pin!(frames);
            if prefix {
                output.emit(frame(23)).await?;
                let page = frames.try_next().await?.unwrap();
                assert_eq!(page.column(0).as_ref(), &Int64Array::from(vec![23]));
            }
            if complete {
                output.finish().await?;
                if !prefix {
                    let page = frames.try_next().await?.unwrap();
                    assert_eq!((page.num_rows(), page.num_columns()), (0, 1));
                    assert_eq!(page.schema().field(0).name(), "value");
                }
                assert!(frames.try_next().await?.is_none());
            } else {
                drop(output);
                let error = frames.try_next().await.expect_err("disconnected producer was accepted");
                assert!(error.to_string().contains("producer lost"));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn one_frame_requires_consumer_credit() -> Result<()> {
    let schema = vec![Field::new("value", TypeSpec::Int)];
    let (mut output, frames) = pipe(&schema);
    let mut frames = std::pin::pin!(frames);
    output.emit(frame(1)).await?;
    let mut second = std::pin::pin!(output.emit(frame(2)));
    assert!(poll!(&mut second).is_pending(), "second page was accepted before consumption");
    let page = frames.try_next().await?.unwrap();
    assert_eq!(page.column(0).as_ref(), &Int64Array::from(vec![1]));
    second.await?;
    let page = frames.try_next().await?.unwrap();
    assert_eq!(page.column(0).as_ref(), &Int64Array::from(vec![2]));
    Ok(())
}

async fn commit(job: &JobAssignment, events: &mut Events<'_>) -> Result<Report> {
    let JobTask::Execute(work) = &job.task else { panic!() };
    let task = crate::task(work, &job.lease);
    let coverage = Coverage {
        root: "coverage".into(),
        order: "order".into(),
        completed: 2,
        scopes: 2,
        ready: None,
        routes: None,
    };
    let port = PortReceipt {
        rows: 3,
        artifact: ArtifactId("output".into()),
        offsets: "offsets".into(),
        blobs: None,
    };
    task.complete(work.units.first().unwrap().clone(), Map::from([(String::new(), port)]), coverage, events)
        .await
}

#[tokio::test]
async fn only_acknowledged_progress_yields_a_terminal_report() -> Result<()> {
    let job = assignment::assignment(ComputeShape::Expand1ToN);
    let JobTask::Execute(work) = &job.task else { panic!() };
    let (_stop, cancelled) = watch::channel(false);
    let (tx, mut rx) = mpsc::channel(2);
    let mut events = Events::new(&job.lease, cancelled, tx);
    let report = commit(&job, &mut events).await?;
    assert_eq!(report.metrics.rows, 3);
    events.finish(report).await?;
    let first = rx.recv().await.unwrap();
    let second = rx.recv().await.unwrap();
    assert!(rx.recv().await.is_none());
    assert!(job.accepts(&first, job.lease.eviction_epoch, 0), "invalid receipt sequence or fields");
    assert!(job.accepts(&second, job.lease.eviction_epoch, 1), "invalid terminal sequence");
    let JobUpdate::Committed(bundle) = first.update else { panic!() };
    assert_eq!((bundle.execution, bundle.dependencies), (work.execution.clone(), work.dependencies.clone()));
    assert_eq!((bundle.coverage.root.as_str(), bundle.coverage.order.as_str()), ("coverage", "order"));
    assert_eq!((bundle.coverage.scopes, bundle.coverage.completed), (2, 2));
    assert_eq!(bundle.ports[""].rows, 3);
    let JobUpdate::Finished { metrics, failed_rows, segments_root } = second.update else { panic!() };
    assert_eq!((metrics.rows, failed_rows, segments_root), (3, 0, None));
    Ok(())
}

#[tokio::test]
async fn cancellation_interrupts_blocked_terminal_delivery() -> Result<()> {
    let job = assignment::assignment(ComputeShape::Expand1ToN);
    let (stop, cancelled) = watch::channel(false);
    let (tx, mut rx) = mpsc::channel(1);
    let mut events = Events::new(&job.lease, cancelled, tx);
    let report = commit(&job, &mut events).await?;
    let mut finish = std::pin::pin!(events.finish(report));
    assert!(poll!(&mut finish).is_pending());
    stop.send(true).unwrap();
    assert!(matches!(poll!(&mut finish), std::task::Poll::Ready(Err(_))), "terminal ignored cancellation");
    assert!(matches!(rx.recv().await.unwrap().update, JobUpdate::Committed(_)));
    assert!(rx.recv().await.is_none());
    Ok(())
}

#[tokio::test]
async fn disconnected_or_cancelled_grants_cannot_commit() {
    let job = assignment::assignment(ComputeShape::Expand1ToN);
    for failure in ["cancel", "watch", "receiver"] {
        let (stop, cancelled) = watch::channel(false);
        let (tx, rx) = mpsc::channel(2);
        let mut events = Events::new(&job.lease, cancelled, tx);
        match failure {
            "cancel" => stop.send(true).unwrap(),
            "watch" => drop(stop),
            _ => drop(rx),
        }
        assert!(commit(&job, &mut events).await.is_err(), "accepted {failure}");
    }
}

/// A stop decision carries no loop grant. A joined node accepts it as one
/// dense `until` port and still rejects a second unbundled port.
#[test]
fn joined_node_accepts_a_loop_stop_decision() -> Result<()> {
    use tl_graph::{InputRef, LineageId, LoopBindings, LoopStage, OpNode, PersistMode, UNTIL_COLUMN};
    let input = InputRef { node: LineageId("current".into()), port: None, column: Some(0) };
    let inputs = tl_core::Map::from([("$0.0".to_owned(), input)]);
    let mut op = OpNode {
        id: LineageId("until".into()),
        kind: OpKind::Loop {
            body: Box::default(),
            stop_cond: Some("($0.0 >= 20)".into()),
            max_iters: None,
            bindings: LoopBindings { stop_inputs: inputs.clone(), ..Default::default() },
        },
        inputs,
        actors: vec![],
        outputs: tl_core::Map::from([(String::new(), vec![Field::new(UNTIL_COLUMN, TypeSpec::Bool)])]),
        op_hash: "loop-until".into(),
        persist: PersistMode::Stored,
        hints: Default::default(),
    };
    assert_eq!(op.loop_stage(), Some(LoopStage::Until));
    let stage = tl_work::StageWork {
        value_policy: None,
        answers: Vec::new(),
        provenance: Default::default(),
        sql_partitions: false,
        node_id: op.id.clone(),
        lineage_hash: op.id.0.clone(),
        canonical_op_hash: "until-exec".into(),
        work: tl_work::WorkKind::Loop,
        volume: tl_work::WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 },
        mask: Default::default(),
        row_filter: Default::default(),
        checkpoints: Default::default(),
    };
    let units = tl_core::Set::from([tl_work::UnitKey::Chunk("feedback-unit".into())]);
    let check = |op: &OpNode| {
        let task = Task {
            execution: "e",
            dependencies: "d",
            attempt: 1,
            operation: op,
            stage: &stage,
            units: &units,
        };
        hosted::joined_assignment(task, false, false)
    };
    check(&op)?;
    op.outputs.insert("other".into(), vec![]);
    assert!(check(&op).is_err(), "a second unbundled port");
    Ok(())
}
