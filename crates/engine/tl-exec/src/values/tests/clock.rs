//! Automatic reuse pays for its probes: the host clock decides.
use crate::values::{
    Reuse, ValueMode, ValuePolicy,
    tests::{Index, Repeat, Rows, operation, page, ready},
};
use crate::{Destination, PortReceipt, Read, Streams, UnitRef, ValueEntry, ValueIndex, ValueKey};
use arrow_array::RecordBatch;
use futures_util::future::BoxFuture;
use std::sync::{Arc, atomic::AtomicU64, atomic::Ordering};
use std::time::Duration;
use tl_core::Result;

/// An index known to hold values worth 1 ms each. Every reading of the clock
/// finds it `step` later.
struct Timed {
    index: Index,
    step: Duration,
    readings: AtomicU64,
}

impl ValueIndex for Timed {
    fn probe_batch<'a>(
        &'a self,
        op: &'a str,
        keys: &'a [ValueKey],
    ) -> BoxFuture<'a, Result<Vec<Option<RecordBatch>>>> {
        self.index.probe_batch(op, keys)
    }
    fn record_batch<'a>(&'a self, op: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        self.index.record_batch(op, entries)
    }
    fn measured<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Option<u64>> {
        Box::pin(std::future::ready(Some(1_000_000)))
    }
}

impl Streams for Timed {
    type Input = futures_util::stream::Empty<Result<RecordBatch>>;
    fn value_index(&self) -> Option<&dyn ValueIndex> {
        Some(self)
    }
    fn spool(&self, domains: usize) -> Result<Box<dyn crate::Lag>> {
        self.index.spool(domains)
    }
    fn clock(&self) -> Duration {
        self.step * self.readings.fetch_add(1, Ordering::Relaxed) as u32
    }
    async fn input(&self, _: Read<'_>) -> Result<Self::Input> {
        unreachable!()
    }
    fn delivery_order(&self, _: &UnitRef, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    async fn literal(&self, _: Destination) -> Result<PortReceipt> {
        unreachable!()
    }
}

fn calls(step: Duration, args: &[&str]) -> Result<Vec<String>> {
    let (op, args) = (operation(), page(args));
    let host = Timed { index: Index::default(), step, readings: AtomicU64::new(0) };
    let binding = crate::invocation::Binding::new(&op)?;
    let run = |mode| {
        let mut reuse = Reuse::new(ValuePolicy { probe: mode, fill: mode }, &op, "op")?;
        reuse.flights = Some(Arc::default());
        let (mut worker, mut rows) = (Repeat::default(), Rows::default());
        ready(reuse.run(&binding, args.clone(), &mut worker, &mut rows, &host, 0))?;
        Ok(worker.calls)
    };
    assert!(!run(ValueMode::Force)?.is_empty(), "nothing is stored yet");
    run(ValueMode::Auto)
}

#[test]
fn automatic_reuse_takes_hits_only_when_the_probe_was_cheaper() -> Result<()> {
    let args = ["a", "b", "c"];
    assert!(calls(Duration::from_micros(10), &args)?.is_empty(), "3 ms of compute for 10 µs of probing");
    assert_eq!(
        calls(Duration::from_secs(1), &args)?,
        ["a", "b", "c"],
        "the probe took longer than the calls"
    );
    Ok(())
}

#[test]
fn a_repeated_hit_saves_one_call_per_row() -> Result<()> {
    // Three rows save 3 ms, which has to be twice the 2 ms of probing.
    // Regression: rows after the first counted twice, for 5 ms in total.
    let args = ["a", "a", "a"];
    assert_eq!(calls(Duration::from_millis(2), &args)?, args);
    assert!(calls(Duration::from_millis(1), &args)?.is_empty());
    Ok(())
}
