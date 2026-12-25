#[path = "../../tl-work/tests/support/branch.rs"]
mod branch;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::Schema;
use futures_core::Stream;
use futures_util::stream;
use std::future::poll_fn;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::task::{Context, Poll, Waker};
use tl_core::{Map, Result, Set, runtime};
use tl_exec::{Emission, Invocation, Output, Read, Streams, Task, WorkerCall, execute};
use tl_graph::{ComputeShape, InvocationScope, OpKind, OpNode};
use tl_work::{
    BucketKey, ChangedUnit, CheckpointRef, ChunkVersion, Destination, MaskSpec, PortReceipt, StageWork,
    UnitKey, WorkKind,
};

fn ready<T>(f: impl Future<Output = T> + Send) -> T {
    let mut f = std::pin::pin!(f);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..8 {
        if let Poll::Ready(value) = f.as_mut().poll(&mut cx) {
            return value;
        }
    }
    panic!("expected independent input opens to make progress")
}

fn domain(n: usize) -> RecordBatch {
    RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(n)),
    )
    .unwrap()
}

fn values(name: &str, start: i64, n: usize) -> RecordBatch {
    let array: ArrayRef = Arc::new(Int64Array::from_iter_values(start..(start + n as i64)));
    RecordBatch::try_from_iter([(name, array)]).unwrap()
}

#[derive(Default)]
struct Input {
    opened: AtomicUsize,
    bad: Option<&'static str>,
}

impl Streams for Input {
    type Input = stream::Iter<std::vec::IntoIter<Result<RecordBatch>>>;
    fn delivery_order(&self, _: &tl_work::UnitKey, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, unit } = read else { panic!() };
        let start = match unit.key() {
            "z" => 11,
            "a" => 21,
            _ => panic!(),
        };
        self.opened.fetch_add(1, Ordering::SeqCst);
        poll_fn(|cx| {
            if self.opened.load(Ordering::SeqCst).is_multiple_of(2) {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
        let mut pages = match slot.as_str() {
            "row" => vec![Ok(domain(2)), Ok(domain(1))],
            "pos:0" => vec![Ok(values("pos:0", start, 1)), Ok(values("pos:0", start + 1, 2))],
            _ => panic!(),
        };
        if slot == "pos:0" {
            match self.bad {
                Some("short") => {
                    pages.pop();
                }
                Some("long") => pages.push(Ok(values(slot, 0, 1))),
                Some("name") => pages[0] = Ok(values("foreign", 0, 1)),
                Some("late") => pages.push(Err(runtime("late slot failure"))),
                _ => (),
            }
        }
        Ok(stream::iter(pages))
    }
    async fn literal(&self, destination: Destination) -> Result<PortReceipt> {
        let op = branch::numbers::input();
        assert_eq!(destination.output.node, op.id);
        assert!(destination.output.port.is_none());
        assert_eq!(destination.unit.key(), op.id.0);
        Ok(PortReceipt {
            rows: 2,
            artifact: tl_run::ArtifactId("stored".into()),
            offsets: "dense".into(),
            blobs: None,
        })
    }
    async fn persist(
        &self,
        _: Destination,
        _: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        panic!()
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

#[derive(Default)]
struct Leaf {
    fault: &'static str,
    calls: usize,
}
impl WorkerCall for Leaf {
    async fn call(
        &mut self,
        inv: Invocation<'_>,
        out: &mut tl_exec::CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        self.calls += 1;
        let start = if inv.shape() == ComputeShape::Source {
            assert!(inv.batches().is_empty());
            if self.fault == "empty" {
                return Ok(());
            }
            99
        } else {
            let slot = &inv.batches()["pos:0"];
            assert_eq!(inv.batches()["row"].num_rows(), slot.num_rows());
            assert_eq!(slot.num_rows(), 1);
            slot.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)
        };
        if self.fault == "call" && start == 12 {
            return Err(tl_core::Error::Call("bad row".into()));
        }
        if self.fault == "foreign" {
            let other = Job::row().0;
            let swapped = Invocation::bind(&other, None, inv.into_batches())?;
            if !swapped.bound_to(&other, out) {
                return Err(runtime("foreign sink"));
            }
        }
        if self.fault == "drop" {
            return Ok(());
        }
        let count = if self.fault == "extra" { 2 } else { 1 };
        let name = if self.fault == "schema" { "wrong" } else { "value" };
        let port = (self.fault == "port").then(|| "wrong".into());
        let mut batch = values(name, start * 2, count);
        if self.fault == "metadata" {
            batch.schema_metadata_mut().insert("tl.state".into(), "foreign".into());
        }
        let parent = (self.fault == "parent").then_some(0);
        out.emit(Emission { group: None, batch, port, parent }).await?;
        if self.fault == "ignore" {
            // Valid prefix and matching final length must never mask a failed delivery.
            let extra = Emission {
                group: None,
                batch: values(name, 0, 1),
                port: Some("foreign".into()),
                parent: None,
            };
            let _ = out.emit(extra).await;
        }
        if self.fault == "late" {
            return Err(runtime("late failure"));
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        self.fault == "cancel"
    }
    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        panic!()
    }
}

struct Job(OpNode, StageWork, Set<UnitKey>);
impl Job {
    fn new(op: OpNode, work: WorkKind, units: Set<UnitKey>) -> Self {
        let (_, mut stage, _) = branch::task(ComputeShape::Expand1ToN);
        stage.node_id = op.id.clone();
        stage.lineage_hash = op.id.0.clone();
        stage.canonical_op_hash = op.op_hash.clone();
        stage.work = work;
        Self(op, stage, units)
    }
    fn task(&self) -> Task<'_> {
        Task {
            operation: &self.0,
            execution: "run",
            dependencies: "deps",
            stage: &self.1,
            units: &self.2,
            attempt: 1,
        }
    }
    fn row() -> Self {
        let chunks = ["z", "a"].map(|v| ChunkVersion { hash: v.into(), rows: 3, ..Default::default() });
        let units = chunks.iter().map(|c| UnitKey::Chunk(c.hash.clone())).collect();
        Self::new(branch::numbers::compute(ComputeShape::Map1To1), WorkKind::Chunked(chunks.to_vec()), units)
    }
    fn run(&self, input: &Input, leaf: &mut Leaf, sink: &mut Sink) -> Result<u64> {
        ready(execute(self.task(), input, leaf, sink))
    }
}

#[test]
fn aligns_streams_in_driver_order_even_when_pages_differ() -> Result<()> {
    for selected in [true, false] {
        let mut job = Job::row();
        if selected {
            job.1.work = WorkKind::Selected;
            job.1.mask = MaskSpec::Changes(
                ["z", "a"]
                    .map(|v| ChangedUnit {
                        unit: UnitKey::Chunk(v.into()),
                        positions: "stable".into(),
                        rows: 3,
                    })
                    .to_vec(),
            );
        }
        let mut sink = Sink::default();
        let input = Input::default();
        assert_eq!(job.run(&input, &mut Leaf::default(), &mut sink)?, 6);
        assert_eq!(input.opened.load(Ordering::SeqCst), 4);
        let observed: Vec<_> = sink
            .0
            .iter()
            .map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0))
            .collect();
        assert_eq!(observed, [22, 24, 26, 42, 44, 46]);
    }
    Ok(())
}

#[test]
fn refuses_missing_late_foreign_and_cancelled_rows() {
    let mut job = Job::row();
    for bad in ["short", "long", "late", "name"] {
        let input = Input { bad: Some(bad), ..Default::default() };
        assert!(job.run(&input, &mut Leaf::default(), &mut Sink::default()).is_err(), "{bad}");
    }
    for fault in
        ["drop", "extra", "schema", "port", "late", "cancel", "ignore", "metadata", "parent", "foreign"]
    {
        let mut worker = Leaf { fault, ..Default::default() };
        let mut sink = Sink::default();
        assert!(job.run(&Input::default(), &mut worker, &mut sink).is_err(), "{fault}");
        assert_eq!(sink.0.len(), usize::from(matches!(fault, "late" | "ignore")));
    }
    job.2.pop_first();
    let input = Input::default();
    assert!(job.run(&input, &mut Leaf::default(), &mut Sink::default()).is_err());
    assert_eq!(input.opened.load(Ordering::SeqCst), 0);
}

#[test]
fn source_completes_once_even_when_empty() {
    let mut op = branch::numbers::compute(ComputeShape::Expand1ToN);
    op.inputs.clear();
    let OpKind::Compute { call, shape, .. } = &mut op.kind else { panic!() };
    *shape = ComputeShape::Source;
    call.scope = InvocationScope::Once;
    call.args.clear();
    let job = Job::new(op, WorkKind::Source, Set::from([UnitKey::Global]));
    for fault in ["", "empty", "late"] {
        let mut leaf = Leaf { fault, ..Default::default() };
        let mut sink = Sink::default();
        let input = Input::default();
        let result = job.run(&input, &mut leaf, &mut sink);
        assert_eq!(result.is_err(), fault == "late");
        if fault != "late" {
            assert_eq!(result.unwrap(), 1);
        }
        assert_eq!(sink.0.len(), usize::from(fault != "empty"));
        assert_eq!(leaf.calls, 1);
        assert_eq!(input.opened.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn literal_uses_only_the_assigned_source() -> Result<()> {
    let op = branch::numbers::input();
    let mut job = Job::new(op.clone(), WorkKind::Source, Set::from([UnitKey::Chunk(op.id.0.clone())]));
    let input = Input::default();
    let receipt = ready(tl_exec::literal(job.task(), &input))?;
    assert_eq!(receipt.rows, 2);
    assert_eq!(input.opened.load(Ordering::SeqCst), 0);
    job.2 = Set::from([UnitKey::Chunk("foreign".into())]);
    assert!(ready(tl_exec::literal(job.task(), &input)).is_err());
    Ok(())
}

#[test]
fn rejects_mismatched_direct_bindings() {
    let mut op = Job::row().0;
    let input = |n, slot: &str| Map::from([("row".into(), domain(n)), ("pos:0".into(), values(slot, 3, 2))]);
    Invocation::bind(&op, None, input(2, "pos:0")).unwrap();
    assert!(Invocation::bind(&op, None, input(1, "pos:0")).is_err(), "alignment");
    assert!(Invocation::bind(&op, None, input(2, "pos:1")).is_err(), "name");
    let mut wrong = input(2, "pos:0");
    wrong.insert("row".into(), values("row", 0, 2));
    assert!(Invocation::bind(&op, None, wrong).is_err(), "domain");
    for width in ["0", "-1", "bad", "2"] {
        op.hints.insert("batch".into(), width.into());
        assert!(Invocation::bind(&op, None, input(2, "pos:0")).is_err(), "{width}");
    }
}

#[path = "driver/failures.rs"]
mod failures;
#[path = "driver/reuse.rs"]
mod reuse;
#[path = "driver/shared.rs"]
mod shared;
