//! What a recovery-aware sink sees around a failure: each row has either its
//! result or its gap, and an error that is not a failed row ends the task.
use super::divide::{DOUBLED, Eight, Pair, Tight, job, numbers};
use super::*;
use failures::Gaps;
use tl_core::Error;
use tl_exec::{Action, Attempts, CheckedOutput, InputEvent};

/// Every row but `huge` has its result, and `huge` its gap.
fn only_huge_fails(mut worker: impl WorkerCall, width: Option<&str>, huge: i64) {
    let mut sink = Gaps::default();
    let job = job(ComputeShape::Map1To1, width);
    let error = ready(execute(job.task(), &Eight, &mut worker, &mut sink)).unwrap_err();
    assert!(matches!(error, Error::Call(_)), "{error}");
    let expected: Vec<_> = DOUBLED.into_iter().filter(|n| *n != huge * 2).collect();
    assert_eq!(numbers(&sink.0.0), expected, "{width:?} {huge}");
    assert_eq!(sink.1.iter().map(|(row, _)| i64::from(*row)).collect::<Vec<_>>(), [huge - 1]);
}

#[test]
fn a_vector_that_never_fits_leaves_its_siblings_alone() {
    // Regression: at width 1 a call still held every row that was left. Its
    // failure named the rows before it again and skipped those after it.
    for huge in 1..=8 {
        for width in [Some("4"), Some("1"), None] {
            only_huge_fails(Tight { huge: Some(huge), ..Tight::new(4) }, width, huge);
        }
    }
}

#[test]
fn a_replica_that_never_fits_leaves_the_others_alone() {
    for huge in 1..=8 {
        for width in [None, Some("1"), Some("2"), Some("4")] {
            only_huge_fails(Pair(Tight { huge: Some(huge), ..Tight::new(4) }), width, huge);
        }
    }
}

/// A host that reports no process.
struct Nobody(Tight);
impl WorkerCall for Nobody {
    fn parallelism(&self) -> usize {
        0
    }
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        self.0.call(inv, out).await
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
}

#[test]
fn no_reported_parallelism_counts_as_one() -> Result<()> {
    for retries in ["1", "2"] {
        let mut job = job(ComputeShape::Map1To1, None);
        job.op.hints.insert("retries".into(), retries.into());
        let mut sink = Sink::default();
        assert_eq!(ready(execute(job.task(), &Eight, &mut Nobody(Tight::new(4)), &mut sink))?, 8);
        assert_eq!(numbers(&sink.0), DOUBLED);
    }
    Ok(())
}

#[test]
fn isolated_slices_follow_a_reduced_width() -> Result<()> {
    let mut job = job(ComputeShape::Map1To1, Some("2"));
    job.op.hints.insert("retries".into(), "2".into());
    let (mut worker, mut sink) = (Tight::new(1), Sink::default());
    assert_eq!(ready(execute(job.task(), &Eight, &mut worker, &mut sink))?, 8);
    assert_eq!(numbers(&sink.0), DOUBLED);
    assert_eq!(worker.calls, [2, 2, 1, 1, 1, 1, 1, 1], "each later row has its own attempts");
    Ok(())
}

/// Fails ordinarily `flaky` times, then runs out of memory above vectors of two.
struct Budget<'a> {
    job: &'a Job,
    flaky: usize,
    spent: Vec<u32>,
}
impl WorkerCall for Budget<'_> {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        self.spent.push(inv.spent());
        let mut attempts = Attempts::start(self.job.task())?.spend(inv.spent())?;
        let rows = numbers(&[inv.batches()["pos:0"].clone()]);
        let mut event = InputEvent::Ready { rows: rows.len() as u64 };
        loop {
            event = match attempts.step(event)? {
                Action::RetryAfterMs(_) => InputEvent::RetryDue,
                Action::Invoke { .. } if self.flaky > 0 => {
                    self.flaky -= 1;
                    InputEvent::Failed(Error::Call("flaky".into()))
                }
                Action::Invoke { .. } if inv.width().is_some_and(|width| width > 2) => {
                    InputEvent::OutOfMemory { divided: out.divide(attempts.spent()) }
                }
                Action::Invoke { .. } => {
                    let parent = None;
                    for row in &rows {
                        let batch = values("value", row * 2, 1);
                        out.emit(Emission { group: None, batch, port: None, parent }).await?;
                    }
                    InputEvent::End
                }
                Action::Finish => return Ok(()),
                Action::Divide => return Err(Error::Call("out of memory".into())),
                Action::Fail(error) => return Err(error),
            };
        }
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn cancelled(&self) -> bool {
        false
    }
}

#[test]
fn dividing_a_call_keeps_the_attempts_it_used() -> Result<()> {
    let mut job = job(ComputeShape::Map1To1, Some("4"));
    job.op.hints.insert("retries".into(), "3".into());
    for (flaky, spent) in [(0, [0, 0, 0, 0]), (2, [0, 2, 0, 0])] {
        let mut worker = Budget { job: &job, flaky, spent: vec![] };
        let mut sink = Sink::default();
        assert_eq!(ready(execute(job.task(), &Eight, &mut worker, &mut sink))?, 8);
        assert_eq!(numbers(&sink.0), DOUBLED);
        assert_eq!(worker.spent, spent, "only the failed rows are charged");
    }
    Ok(())
}

/// Two processes that return rows as they finish.
#[derive(Default)]
struct Overlapped(Recorder);
#[derive(Default)]
struct Recorder(Vec<u32>);

impl WorkerCall for Overlapped {
    fn parallelism(&self) -> usize {
        2
    }
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        for replica in inv.split(out.scopes(), 2)? {
            let replica = replica?;
            let start = replica.start as u64;
            replica.invoke(&mut self.0, &mut Shift(out, start)).await?;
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

impl WorkerCall for Recorder {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        self.0.push(inv.spent());
        let rows = numbers(&[inv.batches()["pos:0"].clone()]);
        for (parent, row) in (0..).zip(rows).collect::<Vec<_>>().into_iter().rev() {
            let batch = values("value", row * 2, 1);
            out.emit(Emission { group: None, batch, port: None, parent: Some(parent) }).await?;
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

/// Moves the rows of a replica to their place in the whole call.
struct Shift<'a, O>(&'a mut O, u64);
impl<O: Output> Output for Shift<'_, O> {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.0.missing()
    }
    fn completion_order(&self) -> bool {
        self.0.completion_order()
    }
    async fn emit(&mut self, mut item: Emission) -> Result<()> {
        item.parent = item.parent.map(|parent| parent + self.1);
        self.0.emit(item).await
    }
}

#[test]
fn replicas_of_one_concurrent_attempt_get_a_single_attempt() -> Result<()> {
    // Regression: each replica started with the whole budget again.
    let mut job = job(ComputeShape::Map1To1, None);
    job.op.hints = [("retries", "3"), ("concurrency", "2")].map(|(k, v)| (k.into(), v.into())).into();
    let (mut worker, mut sink) = (Overlapped::default(), Gaps::default());
    assert_eq!(ready(execute(job.task(), &Eight, &mut worker, &mut sink))?, 8);
    assert_eq!(worker.0.0, [u32::MAX; 4]);
    assert_eq!(numbers(&sink.0.0), DOUBLED);
    Ok(())
}

/// Row 2 fails as a call. Then row 3 meets `fatal`.
struct Broken {
    fatal: Error,
    seen: Vec<i64>,
}
impl WorkerCall for Broken {
    async fn call(&mut self, inv: Invocation<'_>, out: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
        for (row, x) in (0..).zip(numbers(&[inv.batches()["pos:0"].clone()])) {
            self.seen.push(x);
            match x {
                2 => {
                    if inv.batches()["row"].num_rows() > 1 {
                        out.missing().unwrap().push((row, "bad row".into()));
                        continue;
                    }
                    return Err(Error::Call("bad row".into()));
                }
                3 => return Err(self.fatal.clone()),
                _ => {
                    let batch = values("value", x * 2, 1);
                    out.emit(Emission { group: None, batch, port: None, parent: None }).await?;
                }
            }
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

/// Refuses its second row, as a failed call or otherwise.
struct Full(Gaps, Error);
impl Output for Full {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.0.missing()
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        if self.0.0.0.len() == 1 { Err(self.1.clone()) } else { self.0.emit(item).await }
    }
}

#[test]
fn a_fatal_error_is_never_hidden_behind_a_failed_row() {
    // Regression: the first failed row was returned, and later rows ran on.
    for retries in ["1", "2"] {
        let mut job = job(ComputeShape::Map1To1, None);
        job.op.hints.insert("retries".into(), retries.into());
        let mut worker = Broken { fatal: runtime("worker lost"), seen: vec![] };
        let error = ready(execute(job.task(), &Eight, &mut worker, &mut Gaps::default())).unwrap_err();
        assert_eq!(error, runtime("worker lost"), "retries={retries}");
        assert_eq!(worker.seen, [1, 2, 3]);
    }
    // A sink failure is fatal even if it looks like a failed call.
    for refusal in [runtime("disk full"), Error::Call("disk full".into())] {
        for retries in ["1", "2"] {
            let mut job = job(ComputeShape::Map1To1, None);
            job.op.hints.insert("retries".into(), retries.into());
            let mut worker = Tight { huge: Some(1), ..Tight::new(4) };
            let mut sink = Full(Gaps::default(), refusal.clone());
            let error = ready(execute(job.task(), &Eight, &mut worker, &mut sink)).unwrap_err();
            assert_eq!(error, runtime("disk full"), "retries={retries}");
            assert_eq!(sink.0.1.len(), 1, "no gap for the refused row");
            assert_eq!(numbers(&sink.0.0.0), [4]);
        }
        // The refusal of one row says nothing about the rows after it.
        let mut worker = Tight::new(4);
        let mut sink = Full(Gaps::default(), refusal);
        let job = job(ComputeShape::Map1To1, None);
        let error = ready(execute(job.task(), &Eight, &mut worker, &mut sink)).unwrap_err();
        assert_eq!((error, sink.0.1.len(), worker.calls), (runtime("disk full"), 0, vec![4]));
    }
}

#[test]
fn rows_and_gaps_never_exceed_the_call() {
    /// Delivers every row and names one of them as failed as well.
    struct Twice;
    impl WorkerCall for Twice {
        async fn call(
            &mut self,
            inv: Invocation<'_>,
            out: &mut CheckedOutput<'_, impl Output>,
        ) -> Result<()> {
            for x in numbers(&[inv.batches()["pos:0"].clone()]) {
                let batch = values("value", x * 2, 1);
                out.emit(Emission { group: None, batch, port: None, parent: None }).await?;
            }
            out.missing().unwrap().push((0, "bad row".into()));
            Err(Error::Call("bad row".into()))
        }
        async fn close(&mut self) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn cancelled(&self) -> bool {
            false
        }
    }
    let job = job(ComputeShape::Map1To1, None);
    let error = ready(execute(job.task(), &Eight, &mut Twice, &mut Gaps::default())).unwrap_err();
    assert!(error.to_string().contains("rows and gaps differ"), "{error}");
}

#[test]
fn a_call_can_be_cancelled_before_it_starts() -> Result<()> {
    let job = row_job();
    let mut attempts = Attempts::start(job.task())?;
    assert_eq!(attempts.step(InputEvent::Cancel)?, Action::Fail(runtime("execution cancelled")));
    assert!(attempts.step(InputEvent::Ready { rows: 1 }).is_err());
    Ok(())
}
