//! Call failures: the retry clock backs off on the original invocation, and a
//! recovery-aware sink records failed rows as gaps while later rows still run.
use super::*;

#[test]
fn retry_clock_keeps_the_original_invocation_and_caps_the_backoff() -> Result<()> {
    use tl_exec::{Action, Attempts, InputEvent, Machine};
    let mut job = Job::row();
    job.0.hints.insert("retries".into(), "11".into());
    let mut machine = Attempts::start(job.task())?;
    let unit = job.2.first().unwrap().clone();
    let mut next = InputEvent::Ready { unit, rows: 3 };
    for delay in [100, 200, 400, 800, 1600, 3200, 6400, 10_000, 10_000, 10_000] {
        assert_eq!(machine.step(next)?, [Action::Invoke { rows: 3 }]);
        let error = InputEvent::Failed(runtime("retryable"));
        assert_eq!(machine.step(error)?, [Action::RetryAfterMs(delay)]);
        assert!(machine.step(InputEvent::End).is_err());
        next = InputEvent::RetryDue;
    }
    assert_eq!(machine.step(next)?, [Action::Invoke { rows: 3 }]);
    let last = runtime("exhausted");
    assert_eq!(machine.step(InputEvent::Failed(last.clone()))?, [Action::Fail(last)]);
    assert!(machine.step(InputEvent::RetryDue).is_err());
    Ok(())
}

// A recovery-aware sink keeps a failed call as one explicit gap, at its
// position in the assignment, and every later row is still invoked.
#[derive(Default)]
struct Gaps(Sink, Vec<(u32, String)>);
impl Output for Gaps {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        Some(&mut self.1)
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        self.0.emit(item).await
    }
}

#[test]
fn failed_calls_become_row_gaps_and_later_rows_still_run() {
    for hint in [None, Some(("retries", "2")), Some(("timeout", "1"))] {
        let mut job = Job::row();
        if let Some((key, value)) = hint {
            job.0.hints.insert(key.into(), value.into());
        }
        let mut leaf = Leaf { fault: "call", ..Default::default() };
        let mut sink = Gaps::default();
        let error = ready(execute(job.task(), &Input::default(), &mut leaf, &mut sink)).unwrap_err();
        assert!(matches!(error, tl_core::Error::Call(_)), "{error}");
        assert_eq!(leaf.calls, 6);
        assert_eq!(sink.0.0.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
        assert_eq!(sink.1.len(), 1);
        assert_eq!(sink.1[0].0, 1);
        assert!(sink.1[0].1.contains("bad row"));
    }
    // A plain sink cannot represent gaps, so the call error stops the job.
    let mut leaf = Leaf { fault: "call", ..Default::default() };
    assert!(Job::row().run(&Input::default(), &mut leaf, &mut Sink::default()).is_err());
    assert!(leaf.calls < 6);
}
