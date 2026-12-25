//! Variable-width fills on the streaming path and node-local single-flight,
//! driven through `Reuse::run` with a real binding and checked output.
use super::{Reuse, flight::Flights};
use crate::{
    CheckedOutput, Emission, Invocation, Output, Read, Streams, ValueEntry, ValueIndex, ValueKey, WorkerCall,
};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, StringArray};
use futures_util::future::BoxFuture;
use std::{
    pin::pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use tl_core::{Error, Map, Result, runtime};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputOrder, InputRef, InvocationScope, LineageId, OpKind,
    OpNode, OutputDelivery, PersistMode, Projection, Runtime, TypeSpec,
};
use tl_work::{BucketKey, CheckpointRef, Destination, PortReceipt, UnitKey, ValueMode::Force, ValuePolicy};

pub(super) type Entries = Map<(String, Box<[u8]>), RecordBatch>;

#[derive(Default)]
pub(super) struct Index(pub(super) Mutex<Entries>);
impl ValueIndex for Index {
    fn probe_batch<'a>(
        &'a self,
        op: &'a str,
        keys: &'a [ValueKey],
    ) -> BoxFuture<'a, Result<Vec<Option<RecordBatch>>>> {
        let rows = self.0.lock().unwrap();
        let found = keys.iter().map(|k| rows.get(&(op.to_owned(), k.key.clone())).cloned()).collect();
        Box::pin(std::future::ready(Ok(found)))
    }
    fn record_batch<'a>(&'a self, op: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        let mut rows = self.0.lock().unwrap();
        for e in entries {
            rows.insert((op.to_owned(), e.key.clone()), e.batch.clone());
        }
        Box::pin(std::future::ready(Ok(())))
    }
    fn flight_scope(&self) -> Option<&str> {
        Some("store")
    }
}

/// In-memory spool for the variable-width splice (`scatter::Scatter`).
#[derive(Default)]
struct Spool(Map<usize, std::collections::VecDeque<RecordBatch>>);
impl crate::Lag for Spool {
    fn push(&mut self, slot: usize, page: RecordBatch) -> BoxFuture<'_, Result<()>> {
        self.0.entry(slot).or_default().push_back(page);
        Box::pin(std::future::ready(Ok(())))
    }
    fn pop(&mut self, slot: usize) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(std::future::ready(Ok(self.0.get_mut(&slot).and_then(|q| q.pop_front()))))
    }
    fn discard(&mut self, slot: usize) {
        self.0.remove(&slot);
    }
}

impl Streams for Index {
    type Input = futures_util::stream::Empty<Result<RecordBatch>>;
    fn spool(&self, _: usize) -> Result<Box<dyn crate::Lag>> {
        Ok(Box::<Spool>::default())
    }
    fn value_index(&self) -> Option<&dyn ValueIndex> {
        Some(self)
    }
    async fn input(&self, _: Read<'_>) -> Result<Self::Input> {
        unreachable!("pages are passed to Reuse::run directly")
    }
    fn delivery_order(&self, _: &UnitKey, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn literal(&self, _: Destination) -> Result<PortReceipt> {
        unreachable!()
    }
    async fn persist(
        &self,
        _: Destination,
        _: impl futures_core::Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        unreachable!()
    }
}

/// Repeats each argument: "big" becomes a 2 MiB result, "bad" fails the call
/// after the rows before it were emitted. `pause` yields once before output.
#[derive(Default)]
pub(super) struct Repeat {
    pub(super) calls: Vec<String>,
    pause: bool,
    fail: bool,
    log: Map<BucketKey, CheckpointRef>,
}
impl WorkerCall for Repeat {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        if std::mem::take(&mut self.pause) {
            let mut yielded = false;
            std::future::poll_fn(|_| {
                if std::mem::replace(&mut yielded, true) { Poll::Ready(()) } else { Poll::Pending }
            })
            .await;
        }
        if self.fail {
            return Err(Error::Call("leader failed".into()));
        }
        let args = inv.batches()["pos:0"].column(0).as_any().downcast_ref::<StringArray>().unwrap().clone();
        let schema = Arc::new(arrow_schema::Schema::new(crate::worker_fields(&inv.outputs()[""])?));
        for arg in args.iter().map(Option::unwrap) {
            if arg == "bad" {
                return Err(Error::Call("bad".into()));
            }
            self.calls.push(arg.to_owned());
            let value = if arg == "big" { "x".repeat(2 << 20) } else { arg.repeat(2) };
            let column: ArrayRef = Arc::new(StringArray::from(vec![value]));
            let batch = RecordBatch::try_new(schema.clone(), vec![column]).map_err(runtime)?;
            out.emit(Emission { group: None, parent: None, port: None, batch }).await?;
        }
        Ok(())
    }
    fn cancelled(&self) -> bool {
        false
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        &self.log
    }
}

#[derive(Default)]
pub(super) struct Rows(Vec<String>);
impl Output for Rows {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        let column = item.batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        self.0.extend(column.iter().map(|v| v.unwrap().to_owned()));
        Ok(())
    }
}

pub(super) fn operation() -> OpNode {
    let src = LineageId("src".into());
    let projected = Arg::Input {
        domain: "row".into(),
        delivery: Delivery::Batch,
        value: Projection::Slot("pos:0".into()),
    };
    let call = CallSpec {
        file: "f.py".into(),
        symbol: "repeat".into(),
        constructor: Map::new(),
        scope: InvocationScope::Row,
        output: OutputDelivery::Single,
        order: InputOrder::Input,
        args: Map::from([("pos:0".into(), projected)]),
        key: vec![],
    };
    OpNode {
        id: LineageId("map".into()),
        inputs: Map::from([
            ("row".into(), InputRef { node: src.clone(), port: None, column: None }),
            ("pos:0".into(), InputRef { node: src, port: None, column: Some(0) }),
        ]),
        outputs: Map::from([(
            String::new(),
            vec![Field { name: "out".into(), ty: TypeSpec::Str, key: false }],
        )]),
        actors: vec![],
        persist: PersistMode::Stored,
        op_hash: "op-v1".into(),
        hints: Map::from([("batch".into(), "32".into())]),
        kind: OpKind::Compute {
            runtime: Runtime::Python,
            shape: ComputeShape::Map1To1,
            call: Box::new(call),
        },
    }
}

pub(super) fn page(args: &[&str]) -> Map<String, RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(args.len()));
    let row =
        RecordBatch::try_new_with_options(Arc::new(arrow_schema::Schema::empty()), vec![], &options).unwrap();
    let column: ArrayRef = Arc::new(StringArray::from(args.to_vec()));
    Map::from([
        ("row".into(), row),
        ("pos:0".into(), RecordBatch::try_from_iter([("pos:0", column)]).unwrap()),
    ])
}

fn job(op: &OpNode, flights: &Arc<Flights>) -> Reuse {
    let mut reuse = Reuse::new(ValuePolicy { probe: Force, fill: Force }, op, "op-exec").unwrap();
    reuse.flights = Some(flights.clone());
    reuse
}

pub(super) fn ready<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("unexpected pending future"),
    }
}

/// Run one page through a fresh job; return (worker calls, emitted rows).
fn run(op: &OpNode, index: &Index, args: &[&str], worker: &mut Repeat) -> Result<Vec<String>> {
    let binding = crate::invocation::Binding::new(op)?;
    let mut reuse = job(op, &Arc::default());
    assert!(reuse.dynamic, "a string result is variable-width");
    let mut rows = Rows::default();
    ready(reuse.run(&binding, page(args), worker, &mut rows, index, 0))?;
    Ok(rows.0)
}

#[test]
fn variable_width_results_fill_on_the_streaming_path() -> Result<()> {
    let (op, index) = (operation(), Index::default());
    let mut first = Repeat::default();
    assert_eq!(run(&op, &index, &["a", "b", "c"], &mut first)?, ["aa", "bb", "cc"]);
    assert_eq!(first.calls, ["a", "b", "c"]);
    let mut second = Repeat::default();
    assert_eq!(run(&op, &index, &["c", "b", "a"], &mut second)?, ["cc", "bb", "aa"]);
    assert!(second.calls.is_empty(), "the streamed page filled the index");
    // An in-page alias is computed once and spliced in input order.
    let mut third = Repeat::default();
    assert_eq!(run(&op, &index, &["d", "a", "d"], &mut third)?, ["dd", "aa", "dd"]);
    assert_eq!(third.calls, ["d"]);
    Ok(())
}

#[test]
fn oversized_and_failed_pages_record_nothing() -> Result<()> {
    let (op, index) = (operation(), Index::default());
    let mut worker = Repeat::default();
    assert_eq!(run(&op, &index, &["big"], &mut worker)?[0].len(), 2 << 20);
    assert!(run(&op, &index, &["c", "bad"], &mut worker).is_err());
    assert!(index.0.lock().unwrap().is_empty(), "no oversized row and no row of a failed call");
    let mut again = Repeat::default();
    run(&op, &index, &["big", "c"], &mut again)?;
    assert_eq!(again.calls, ["big", "c"]);
    Ok(())
}

/// Two jobs of one node miss on the same keys: the follower waits for the
/// leader's page and reuses its rows, or computes itself when it fails.
fn concurrent(leader_fails: bool) -> Result<(Vec<String>, Repeat, Repeat)> {
    let (op, index, flights) = (operation(), Index::default(), Arc::new(Flights::default()));
    let binding = crate::invocation::Binding::new(&op)?;
    let (mut lead, mut follow) = (job(&op, &flights), job(&op, &flights));
    let mut leader = Repeat { pause: true, fail: leader_fails, ..Repeat::default() };
    let mut follower = Repeat::default();
    let (mut first, mut second) = (Rows::default(), Rows::default());
    {
        let mut a = pin!(lead.run(&binding, page(&["p", "q"]), &mut leader, &mut first, &index, 0));
        let mut b = pin!(follow.run(&binding, page(&["q", "p", "q"]), &mut follower, &mut second, &index, 0));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(a.as_mut().poll(&mut cx).is_pending(), "the leader pauses inside its call");
        assert!(b.as_mut().poll(&mut cx).is_pending(), "the follower waits instead of computing");
        let Poll::Ready(led) = a.as_mut().poll(&mut cx) else { panic!("leader stalled") };
        assert_eq!(led.is_err(), leader_fails);
        let Poll::Ready(followed) = b.as_mut().poll(&mut cx) else { panic!("follower not released") };
        followed?;
    }
    Ok((second.0, leader, follower))
}

#[test]
fn follower_reuses_the_leaders_rows_in_input_order() -> Result<()> {
    let (rows, leader, follower) = concurrent(false)?;
    assert_eq!(rows, ["qq", "pp", "qq"]);
    assert_eq!(leader.calls, ["p", "q"]);
    assert!(follower.calls.is_empty(), "only the leader computes");
    Ok(())
}

#[test]
fn failed_leader_releases_the_follower_to_compute() -> Result<()> {
    let (rows, _, follower) = concurrent(true)?;
    assert_eq!(rows, ["qq", "pp", "qq"]);
    assert_eq!(follower.calls, ["q", "p"]);
    Ok(())
}

#[test]
fn an_earlier_measurement_enables_auto_until_this_run_measures_cheap() {
    use super::helpers::Cost;
    assert_eq!(Cost::measured_before(1_000).ns, 0, "a cheap earlier measurement keeps reuse off");
    let mut cost = Cost::measured_before(2_000_000);
    assert_ne!(cost.ns, 0, "starts enabled from history");
    cost.record(10, None);
    assert_ne!(cost.ns, 0, "an unusable sample keeps the earlier measurement");
    // Two consecutive cheap samples of 64 rows switch it off.
    cost.record(64, Some((64 * 1_000, false)));
    assert_ne!(cost.ns, 0, "one sample never flips the decision");
    cost.record(64, Some((64 * 1_000, false)));
    assert_eq!(cost.ns, 0);
    assert_eq!(cost.estimate(), Some(1_000), "unusable samples do not count");
    assert_eq!(Cost::default().ns, 0, "unmeasured calls skip probes");
}

/// Keeps the successes of a failed call while `room` bytes are left.
#[derive(Default)]
struct Kept {
    rows: Rows,
    gaps: Vec<(u32, String)>,
    room: usize,
}
impl Output for Kept {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        Some(&mut self.gaps)
    }
    fn retains(&mut self, bytes: usize) -> bool {
        bytes <= self.room
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.rows.emit(item).await
    }
}

/// Skips every "bad" argument and names it after the last row.
struct Skips(Repeat);
impl WorkerCall for Skips {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        let args = inv.batches()["pos:0"].column(0).as_any().downcast_ref::<StringArray>().unwrap().clone();
        let schema = Arc::new(arrow_schema::Schema::new(crate::worker_fields(&inv.outputs()[""])?));
        let mut gaps = Vec::new();
        for (i, arg) in args.iter().map(Option::unwrap).enumerate() {
            if arg == "bad" {
                gaps.push((i as u32, "bad".to_owned()));
                continue;
            }
            let column: ArrayRef = Arc::new(StringArray::from(vec![arg.repeat(2)]));
            let batch = RecordBatch::try_new(schema.clone(), vec![column]).map_err(runtime)?;
            out.emit(Emission { group: None, parent: None, port: None, batch }).await?;
        }
        if gaps.is_empty() {
            return Ok(());
        }
        out.missing().unwrap().extend(gaps);
        Err(Error::Call("bad".into()))
    }
    fn cancelled(&self) -> bool {
        false
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        self.0.actor_log()
    }
}

#[test]
fn reused_values_keep_their_rows_around_a_failed_call() -> Result<()> {
    // Regression: rows after a failed one took the value of the next row, and
    // only the first row of a repeated failed value was named.
    let (op, index) = (operation(), Index::default());
    run(&op, &index, &["v", "w"], &mut Repeat::default())?;
    let binding = crate::invocation::Binding::new(&op)?;
    for args in [
        vec!["a", "bad", "b", "v", "c", "w", "d"],
        vec!["a", "bad", "b", "bad", "c"],
        vec!["bad", "v", "a", "a", "bad", "v"],
        vec!["bad", "v"],
    ] {
        let mut kept = Kept { room: usize::MAX, ..Default::default() };
        let result = ready(job(&op, &Arc::default()).run(
            &binding,
            page(&args),
            &mut Skips(Repeat::default()),
            &mut kept,
            &index,
            0,
        ));
        assert!(matches!(result, Err(Error::Call(_))), "{args:?}");
        let expected: Vec<_> = args.iter().filter(|a| **a != "bad").map(|a| a.repeat(2)).collect();
        assert_eq!(kept.rows.0, expected, "{args:?}");
        let gaps: Vec<_> = (0u32..).zip(&args).filter(|(_, a)| **a == "bad").map(|(i, _)| i).collect();
        assert_eq!(kept.gaps.iter().map(|(i, _)| *i).collect::<Vec<_>>(), gaps, "{args:?}");
    }
    // Without room for the successes the rows of a good page still arrive.
    let mut full = Kept::default();
    let args = ["x", "v", "y", "x"];
    ready(job(&op, &Arc::default()).run(
        &binding,
        page(&args),
        &mut Repeat::default(),
        &mut full,
        &index,
        0,
    ))?;
    assert_eq!(full.rows.0, ["xx", "vv", "yy", "xx"]);
    Ok(())
}
