//! A loop's stop decision is an ordinary relational assignment. Each stop
//! input holds exactly one non-null value across all of its frames. One
//! `true` row stops after the iteration and no row continues.
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
use futures_core::stream::BoxStream;
use futures_util::stream;
use std::{
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};
use tl_core::{Map, Result};
use tl_exec::{
    AssignedUnit, Destination, Emission, Output, PortReceipt, Read, Streams, Task, UnitRef, relational,
};
use tl_graph::{
    Field, InputRef, LineageId, LoopBindings, LoopStage, OpKind, OpNode, PersistMode, Schema, SqlSpec,
    TypeSpec, UNTIL_COLUMN,
};
use tl_types::{StageWork, WorkKind, WorkVolume};

const SLOT: &str = "$0.0";
type Frames = BoxStream<'static, Result<RecordBatch>>;

fn decision() -> OpNode {
    let input = InputRef { node: LineageId("current".into()), port: None, column: Some(0) };
    let inputs = Map::from([(SLOT.to_owned(), input)]);
    OpNode {
        id: LineageId("until".into()),
        kind: OpKind::Loop {
            body: Box::default(),
            stop_cond: Some(format!("({SLOT} >= 20)")),
            max_iters: None,
            bindings: LoopBindings { stop_inputs: inputs.clone(), ..Default::default() },
        },
        inputs,
        actors: vec![],
        outputs: Map::from([(String::new(), vec![Field::new(UNTIL_COLUMN, TypeSpec::Bool)])]),
        op_hash: "loop-until".into(),
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}

fn stage(op: &OpNode) -> StageWork {
    StageWork {
        value_policy: None,
        answers: Vec::new(),
        sql_partitions: false,
        node_id: op.id.clone(),
        canonical_op_hash: "until-exec".into(),
        work: WorkKind::Loop,
        volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: 1 },
        mask: Default::default(),
        row_filter: Default::default(),
    }
}

/// The stop input arrives as these frames, each a page of the one value.
struct Input(Vec<Vec<Option<i64>>>, Arc<AtomicUsize>);
impl Streams for Input {
    type Input = Frames;
    fn clock(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn delivery_order(&self, _: &UnitRef, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Frames> {
        let Read::Unit { slot, .. } = read else { panic!("a stop decision reads no checkpoint") };
        assert_eq!(slot, SLOT);
        let read = self.1.clone();
        let pages = self.0.clone().into_iter().map(move |values| {
            read.fetch_add(1, Ordering::Relaxed);
            let array: ArrayRef = Arc::new(Int64Array::from(values));
            Ok(RecordBatch::try_from_iter([(SLOT, array)]).unwrap())
        });
        Ok(Box::pin(stream::iter(pages)))
    }
    async fn literal(&self, _: Destination) -> Result<PortReceipt> {
        panic!("a stop decision is not a literal")
    }
}

#[derive(Default)]
struct Sink(Vec<RecordBatch>);
impl Output for Sink {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        assert!(item.parent.is_none() && item.port.is_none());
        self.0.push(item.batch);
        Ok(())
    }
}

fn no_sql(_: &SqlSpec, _: Vec<(Schema, Frames)>) -> Result<Frames> {
    unreachable!("a stop decision runs no SQL")
}

/// Run one decision. Returns the emitted `until` values.
fn decide(op: &OpNode, frames: Vec<Vec<Option<i64>>>) -> Result<Vec<bool>> {
    decide_reading(op, frames, &Arc::default())
}

/// Also counts the frames that were read.
fn decide_reading(op: &OpNode, frames: Vec<Vec<Option<i64>>>, read: &Arc<AtomicUsize>) -> Result<Vec<bool>> {
    let stage = stage(op);
    let units = [AssignedUnit { unit: UnitRef::Chunk("feedback-unit".into()), rows: Some(1) }];
    let task = Task {
        execution: "e",
        dependencies: "d",
        attempt: 1,
        operation: op,
        stage: &stage,
        units: &units,
        checkpoints: &Map::new(),
    };
    let (input, fields, mut sink) = (Input(frames, read.clone()), Map::new(), Sink::default());
    let run = relational(task, &input, &fields, no_sql, &mut sink);
    let rows = match pin!(run).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(rows) => rows?,
        Poll::Pending => panic!("in-memory inputs never wait"),
    };
    let mut values = Vec::new();
    for batch in &sink.0 {
        assert_eq!(batch.schema().field(0).name(), UNTIL_COLUMN);
        let column = batch.column(0).as_any().downcast_ref::<BooleanArray>().unwrap();
        values.extend((0..column.len()).map(|i| column.value(i)));
    }
    assert_eq!(rows, values.len() as u64);
    Ok(values)
}

#[test]
fn stop_decision_emits_one_true_row_or_nothing() -> Result<()> {
    let op = decision();
    assert_eq!(op.loop_stage(), Some(LoopStage::Until));
    assert_eq!(decide(&op, vec![vec![Some(25)]])?, [true]);
    assert_eq!(decide(&op, vec![vec![Some(5)]])?, Vec::<bool>::new());
    // Empty frames around the value do not count as rows.
    assert_eq!(decide(&op, vec![vec![], vec![Some(20)], vec![]])?, [true]);
    Ok(())
}

#[test]
fn stop_decision_requires_one_non_null_value_across_all_frames() {
    let op = decision();
    for frames in [
        vec![],
        vec![vec![]],
        vec![vec![None]],
        vec![vec![Some(1), Some(30)]],
        vec![vec![Some(30)], vec![Some(1)]],
    ] {
        assert!(decide(&op, frames.clone()).is_err(), "accepted {frames:?}");
    }
}

#[test]
fn a_second_row_ends_the_read() {
    let read = Arc::default();
    let frames = vec![vec![Some(1)], vec![], vec![Some(2)], vec![Some(3)], vec![Some(4)]];
    let error = decide_reading(&decision(), frames, &read).unwrap_err();
    assert!(error.to_string().contains("exactly one non-null value"), "{error}");
    assert_eq!(read.load(Ordering::Relaxed), 3, "an input of any length is refused early");
}

#[test]
fn compiled_loop_is_never_executed_as_a_stop_decision() {
    let mut op = decision();
    let OpKind::Loop { max_iters, .. } = &mut op.kind else { unreachable!() };
    *max_iters = Some(3);
    assert_eq!(op.loop_stage(), None);
    assert!(decide(&op, vec![vec![Some(25)]]).is_err());
}
