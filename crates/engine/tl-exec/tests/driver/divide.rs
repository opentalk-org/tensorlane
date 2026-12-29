//! Calls that run out of memory. Undelivered rows are called again in smaller
//! parts, delivered rows are kept, and a single row fails as any other call.
use super::*;
use tl_core::Error;
use tl_exec::{Action, Attempts, CheckedOutput, InputEvent};
use tl_graph::{Arg, Delivery};

/// Doubles every row. A vector (or, without a declared width, a call) of more
/// than `room` rows runs out of memory, and so does any vector holding `huge`.
pub(super) struct Tight {
    pub(super) room: usize,
    pub(super) huge: Option<i64>,
    /// Rows that a call without vectors delivers before it fails.
    pub(super) prefix: usize,
    pub(super) tried: Vec<Vec<i64>>,
    /// Rows of each call.
    pub(super) calls: Vec<usize>,
    pub(super) asked: Vec<bool>,
}

impl Tight {
    pub(super) fn new(room: usize) -> Self {
        Self { room, huge: None, prefix: 0, tried: vec![], calls: vec![], asked: vec![] }
    }

    async fn vectors(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        let rows = inv.batches()["pos:0"].column(0).as_any().downcast_ref::<Int64Array>().unwrap().clone();
        let width = inv.width().map_or(rows.len(), |width| width as usize);
        self.calls.push(rows.len());
        let mut parent = 0;
        for vector in rows.values().chunks(width) {
            self.tried.push(vector.to_vec());
            let failed = vector.len() > self.room || self.huge.is_some_and(|huge| vector.contains(&huge));
            let sent = if failed { self.prefix.min(vector.len()) } else { vector.len() };
            for (parent, x) in (parent..).zip(&vector[..sent]) {
                let parent = inv.scoped().then_some(parent);
                out.emit(Emission { group: None, batch: values("value", x * 2, 1), port: None, parent })
                    .await?;
            }
            parent += vector.len() as u64;
            if failed {
                self.asked.push(out.divide(inv.spent()));
                return Err(Error::Call("out of memory".into()));
            }
        }
        Ok(())
    }
}

impl WorkerCall for Tight {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        self.vectors(inv, out).await
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
}

/// Two processes, run in turn so that their rows arrive in order.
pub(super) struct Pair(pub(super) Tight);
impl WorkerCall for Pair {
    fn parallelism(&self) -> usize {
        2
    }
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        for replica in inv.split(out.scopes(), 2)? {
            replica?.invoke(&mut self.0, out).await?;
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
}

/// The eight rows 1..=8 in two pages.
pub(super) struct Eight;
impl Streams for Eight {
    type Input = stream::Iter<std::vec::IntoIter<Result<RecordBatch>>>;
    fn clock(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn delivery_order(&self, _: &UnitRef, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, .. } = read else { panic!() };
        let page = |start| if slot == "row" { domain(4) } else { values(slot, start, 4) };
        Ok(stream::iter(vec![Ok(page(1)), Ok(page(5))]))
    }
    async fn literal(&self, _: Destination) -> Result<PortReceipt> {
        panic!()
    }
}

pub(super) fn job(shape: ComputeShape, batch: Option<&str>) -> Job {
    let mut op = branch::numbers::compute(shape);
    op.hints.clear();
    if let Some(width) = batch {
        op.hints.insert("batch".into(), width.into());
        let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
        let Arg::Input { delivery, .. } = call.args.get_mut("pos:0").unwrap() else { panic!() };
        *delivery = Delivery::Batch;
    }
    Job::new(op, WorkKind::Chunk { key: "z".into(), rows: 8 }, vec![chunk("z", 8)])
}

pub(super) fn numbers(pages: &[RecordBatch]) -> Vec<i64> {
    let column = |b: &RecordBatch| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().clone();
    pages.iter().flat_map(|b| column(b).values().to_vec()).collect()
}

pub(super) const DOUBLED: [i64; 8] = [2, 4, 6, 8, 10, 12, 14, 16];

#[derive(Default)]
struct Parents(Vec<(u64, i64)>);
impl Output for Parents {
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.0.push((item.parent.unwrap(), numbers(&[item.batch])[0]));
        Ok(())
    }
}

#[test]
fn a_vector_is_halved_until_it_fits_and_later_pages_start_there() -> Result<()> {
    let (mut worker, mut sink) = (Tight::new(1), Sink::default());
    let job = job(ComputeShape::Map1To1, Some("4"));
    assert_eq!(ready(execute(job.task(), &Eight, &mut worker, &mut sink))?, 8);
    assert_eq!(numbers(&sink.0), DOUBLED);
    let sizes: Vec<_> = worker.tried.iter().map(Vec::len).collect();
    assert_eq!(sizes, [4, 2, 1, 1, 1, 1, 1, 1, 1, 1], "the second page repeats no failure");
    assert_eq!(worker.asked, [true, true]);
    Ok(())
}

#[test]
fn delivered_rows_are_never_called_again() -> Result<()> {
    let mut worker = Tight { prefix: 1, ..Tight::new(2) };
    let mut sink = Sink::default();
    let job = job(ComputeShape::Map1To1, None);
    assert_eq!(ready(execute(job.task(), &Eight, &mut worker, &mut sink))?, 8);
    assert_eq!(numbers(&sink.0), DOUBLED);
    assert_eq!(worker.tried, [vec![1, 2, 3, 4], vec![2, 3], vec![4], vec![5, 6], vec![7, 8]]);
    Ok(())
}

#[test]
fn replicas_divide_their_own_rows() -> Result<()> {
    for width in [None, Some("2")] {
        let mut worker = Pair(Tight::new(1));
        let mut sink = Sink::default();
        let job = job(ComputeShape::Map1To1, width);
        assert_eq!(ready(execute(job.task(), &Eight, &mut worker, &mut sink))?, 8);
        assert_eq!(numbers(&sink.0), DOUBLED, "{width:?}");
        assert_eq!(worker.0.asked, [true], "one failure sizes both processes: {:?}", worker.0.tried);
    }
    Ok(())
}

#[test]
fn only_the_row_that_never_fits_fails() {
    let (mut worker, mut sink) = (Tight { huge: Some(3), ..Tight::new(4) }, failures::Gaps::default());
    let job = job(ComputeShape::Map1To1, None);
    let error = ready(execute(job.task(), &Eight, &mut worker, &mut sink)).unwrap_err();
    assert!(matches!(error, Error::Call(_)), "{error}");
    assert_eq!(numbers(&sink.0.0), [2, 4, 8, 10, 12, 14, 16], "siblings before and after it are kept");
    assert_eq!(sink.1.iter().map(|(row, _)| *row).collect::<Vec<_>>(), [2]);
    assert_eq!(worker.asked, [true, true, false][..worker.asked.len()]);
    // A sink without gaps stops at the failure.
    let mut worker = Tight { huge: Some(3), ..Tight::new(4) };
    let mut sink = Sink::default();
    assert!(ready(execute(job.task(), &Eight, &mut worker, &mut sink)).is_err());
    assert_eq!(numbers(&sink.0), [2, 4]);
}

#[test]
fn an_expansion_divides_only_before_its_first_child() -> Result<()> {
    let job = job(ComputeShape::Expand1ToN, None);
    let (mut worker, mut sink) = (Tight::new(3), Parents::default());
    assert_eq!(ready(execute(job.task(), &Eight, &mut worker, &mut sink))?, 8);
    assert_eq!(sink.0, (0..8).zip(DOUBLED).collect::<Vec<_>>());
    // The open parent might have more children, so its prefix proves nothing.
    let mut worker = Tight { prefix: 1, ..Tight::new(3) };
    assert!(ready(execute(job.task(), &Eight, &mut worker, &mut Parents::default())).is_err());
    assert_eq!(worker.asked, [false]);
    Ok(())
}

#[test]
fn actors_are_never_divided() {
    let mut job = job(ComputeShape::Map1To1, None);
    job.op.actors = vec!["counter".into()];
    let mut worker = Tight::new(1);
    assert!(ready(execute(job.task(), &Eight, &mut worker, &mut Sink::default())).is_err());
    assert_eq!(worker.asked, [false]);
}

/// Asks to divide and then keeps going, which would deliver rows twice.
struct Careless {
    emits: bool,
}
impl WorkerCall for Careless {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        assert!(out.divide(inv.spent()));
        if self.emits {
            out.emit(Emission { group: None, batch: values("value", 2, 1), port: None, parent: None })
                .await?;
            return Err(Error::Call("out of memory".into()));
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
}

#[test]
fn a_divided_call_must_end_at_once() {
    for emits in [false, true] {
        let job = job(ComputeShape::Map1To1, None);
        let (mut worker, mut sink) = (Careless { emits }, Sink::default());
        let result = ready(execute(job.task(), &Eight, &mut worker, &mut sink));
        assert!(result.unwrap_err().to_string().contains("continued a divided call"));
    }
}

#[test]
fn memory_costs_an_attempt_only_when_the_call_cannot_be_divided() -> Result<()> {
    let mut job = row_job();
    job.op.hints.insert("retries".into(), "2".into());
    let mut attempts = Attempts::start(job.task())?;
    attempts.step(InputEvent::Ready { rows: 8 })?;
    assert_eq!(attempts.step(InputEvent::OutOfMemory { divided: true })?, Action::Divide);
    assert!(attempts.step(InputEvent::RetryDue).is_err(), "the divided call is closed");

    let mut attempts = Attempts::start(job.task())?;
    attempts.step(InputEvent::Ready { rows: 1 })?;
    assert_eq!(attempts.step(InputEvent::OutOfMemory { divided: false })?, Action::RetryAfterMs(100));
    assert_eq!(attempts.step(InputEvent::RetryDue)?, Action::Invoke { rows: 1 });
    let last = attempts.step(InputEvent::OutOfMemory { divided: false })?;
    assert!(matches!(last, Action::Fail(Error::Call(_))));
    Ok(())
}
