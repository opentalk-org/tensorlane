use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch};
use futures_core::Stream;
use std::{
    collections::VecDeque,
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, Waker},
};
use tl_core::{Result, Set, runtime};
use tl_exec::{InputEvent, LoopBody, LoopDriver, Task};
use tl_graph::{OpKind, OpNode, PersistMode};
use tl_work::{StageWork, UnitKey, WorkKind, WorkVolume};

fn operation() -> OpNode {
    OpNode {
        id: Default::default(),
        inputs: Default::default(),
        outputs: Default::default(),
        actors: vec![],
        persist: PersistMode::Stored,
        op_hash: String::new(),
        hints: Default::default(),
        kind: OpKind::Loop {
            body: Default::default(),
            bindings: Default::default(),
            stop_cond: Some("predicate".into()),
            max_iters: Some(3),
        },
    }
}

#[test]
fn iteration_requires_one_non_null_boolean_when_until_is_present() {
    let mut op = operation();
    for rows in [vec![], vec![None], vec![Some(false), Some(true)]] {
        assert!(InputEvent::iteration(&op, 1, rows).is_err());
    }
    assert!(matches!(
        InputEvent::iteration(&op, 1, [Some(false)]).unwrap(),
        InputEvent::Iteration { stop: false, .. }
    ));
    assert!(matches!(
        InputEvent::iteration(&op, 3, [Some(false)]).unwrap(),
        InputEvent::Iteration { stop: true, .. }
    ));
    assert!(matches!(
        InputEvent::iteration(&op, 1, [Some(true)]).unwrap(),
        InputEvent::Iteration { stop: true, .. }
    ));
    if let OpKind::Loop { stop_cond, .. } = &mut op.kind {
        *stop_cond = None;
    }
    assert!(matches!(InputEvent::iteration(&op, 3, []).unwrap(), InputEvent::Iteration { stop: true, .. }));
}

fn stage(op: &OpNode) -> StageWork {
    StageWork {
        value_policy: None,
        node_id: op.id.clone(),
        lineage_hash: "loop".into(),
        canonical_op_hash: "executable".into(),
        work: WorkKind::Loop,
        volume: WorkVolume::Dynamic { blocked_by: vec![] },
        mask: Default::default(),
        row_filter: Default::default(),
        checkpoints: Default::default(),
    }
}

fn task<'a>(operation: &'a OpNode, stage: &'a StageWork, units: &'a Set<UnitKey>) -> Task<'a> {
    Task { execution: "execution", dependencies: "projected", attempt: 1, operation, stage, units }
}

fn ready<T>(f: impl Future<Output = T>) -> T {
    match pin!(f).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("unexpected pending future"),
    }
}

struct Frames(VecDeque<Result<RecordBatch>>);
impl Stream for Frames {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.pop_front())
    }
}

fn frame(rows: Vec<Option<bool>>) -> Result<RecordBatch> {
    let col: ArrayRef = Arc::new(BooleanArray::from(rows));
    RecordBatch::try_from_iter([("until", col)]).map_err(runtime)
}

#[derive(Default)]
struct Body {
    seen: Vec<(u32, Option<u64>)>,
    sealed: Vec<(u32, u64, bool)>,
    predicates: VecDeque<Frames>,
    fail_seal: Option<u32>,
    cancelled: bool,
}
impl LoopBody for Body {
    type Snapshot = u64;
    type Predicate = Frames;
    async fn evaluate(
        &mut self,
        _: Task<'_>,
        iteration: u32,
        previous: Option<&u64>,
    ) -> Result<(u64, Frames)> {
        self.seen.push((iteration, previous.copied()));
        let snapshot = previous.copied().unwrap_or(8) * 2;
        let predicate = self.predicates.pop_front().unwrap_or_else(|| {
            Frames([frame(vec![]), frame(vec![Some(snapshot >= 32)]), frame(vec![])].into())
        });
        Ok((snapshot, predicate))
    }
    async fn seal(&mut self, _: Task<'_>, iteration: u32, snapshot: &u64, stop: bool) -> Result<()> {
        if self.fail_seal == Some(iteration) {
            self.fail_seal = None;
            return Err(runtime("failed seal"));
        }
        self.sealed.push((iteration, *snapshot, stop));
        Ok(())
    }
    fn cancelled(&self) -> bool {
        self.cancelled
    }
}

#[test]
fn driver_retries_only_the_unsealed_iteration_and_returns_the_sealed_result() {
    let op = operation();
    let stage = stage(&op);
    let units = Set::from([UnitKey::Global]);
    let mut driver = LoopDriver::new(task(&op, &stage, &units)).unwrap();
    let mut body = Body { fail_seal: Some(2), ..Default::default() };
    assert!(ready(driver.run(&mut body)).is_err());
    assert_eq!(body.sealed, [(1, 16, false)]);
    assert_eq!(*ready(driver.run(&mut body)).unwrap(), 32);
    assert_eq!(*ready(driver.run(&mut body)).unwrap(), 32);
    assert_eq!(body.seen, [(1, None), (2, Some(16)), (2, Some(16))]);
    assert_eq!(body.sealed, [(1, 16, false), (2, 32, true)]);
}

#[test]
fn driver_checks_every_predicate_frame_even_at_the_bound() {
    let mut op = operation();
    if let OpKind::Loop { max_iters, .. } = &mut op.kind {
        *max_iters = Some(1);
    }
    let stage = stage(&op);
    let units = Set::from([UnitKey::Global]);
    let col: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let wrong = RecordBatch::try_from_iter([("until", col)]).unwrap();
    let yes = || frame(vec![Some(true)]);
    for frames in [
        vec![],
        vec![frame(vec![])],
        vec![frame(vec![None])],
        vec![Ok(wrong)],
        vec![yes(), yes()],
        vec![frame(vec![Some(false), Some(true)])],
        vec![yes(), Err(runtime("truncated stream"))],
    ] {
        let mut driver = LoopDriver::new(task(&op, &stage, &units)).unwrap();
        let mut body = Body::default();
        body.predicates.push_back(Frames(frames.into()));
        assert!(ready(driver.run(&mut body)).is_err());
        assert!(body.sealed.is_empty());
        assert_eq!(*ready(driver.run(&mut body)).unwrap(), 16);
        assert_eq!(body.sealed, [(1, 16, true)]);
    }
}

#[test]
fn bounded_loop_without_a_predicate_stops_at_max_and_honors_cancellation() {
    let mut op = operation();
    if let OpKind::Loop { stop_cond, .. } = &mut op.kind {
        *stop_cond = None;
    }
    let stage = stage(&op);
    let units = Set::from([UnitKey::Global]);
    let mut driver = LoopDriver::new(task(&op, &stage, &units)).unwrap();
    let mut body = Body { cancelled: true, ..Default::default() };
    assert!(ready(driver.run(&mut body)).is_err());
    assert!(body.seen.is_empty());
    body.cancelled = false;
    body.predicates.extend((0..3).map(|_| Frames(VecDeque::new())));
    assert_eq!(*ready(driver.run(&mut body)).unwrap(), 64);
    assert_eq!(body.sealed, [(1, 16, false), (2, 32, false), (3, 64, true)]);
}
