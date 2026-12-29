//! The alias of a parent too large for memory reads its frames one by one.
use crate::values::{
    Reuse,
    tests::{
        Index, Spool,
        bundle::{Expand, expansion, ints},
        ready,
    },
};
use crate::{Destination, Emission, Lag, Output, PortReceipt, Read, Streams, UnitRef, ValueIndex};
use arrow_array::RecordBatch;
use futures_util::future::BoxFuture;
use std::sync::{Arc, Mutex};
use tl_core::Result;
use tl_types::{ValueMode::Force, ValuePolicy};

type Log = Arc<Mutex<Vec<&'static str>>>;

struct Logged(Index, Log);
struct Reads(Spool, Log);
struct Emits(Log);

impl Lag for Reads {
    fn push(&mut self, slot: usize, page: RecordBatch) -> BoxFuture<'_, Result<()>> {
        self.0.push(slot, page)
    }
    fn pop(&mut self, slot: usize) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        self.1.lock().unwrap().push("read");
        self.0.pop(slot)
    }
    fn discard(&mut self, slot: usize) {
        self.0.discard(slot);
    }
}

impl Output for Emits {
    async fn emit(&mut self, _: Emission) -> Result<()> {
        self.0.lock().unwrap().push("emit");
        Ok(())
    }
}

impl Streams for Logged {
    type Input = futures_util::stream::Empty<Result<RecordBatch>>;
    fn spool(&self, _: usize) -> Result<Box<dyn Lag>> {
        Ok(Box::new(Reads(Spool::default(), self.1.clone())))
    }
    fn value_index(&self) -> Option<&dyn ValueIndex> {
        Some(&self.0)
    }
    fn clock(&self) -> std::time::Duration {
        std::time::Duration::ZERO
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

#[test]
fn a_spilled_parent_is_never_loaded_whole() -> Result<()> {
    let op = expansion();
    let binding = crate::invocation::Binding::new(&op)?;
    let mut reuse = Reuse::new(ValuePolicy { probe: Force, fill: Force }, &op, "op")?;
    reuse.flights = None;
    let log = Log::default();
    let host = Logged(Index::default(), log.clone());
    let mut worker = Expand::default();
    // 1000 has two frames and more bytes than a bundle may keep.
    let args = ints(&[1000, 1000, 1000]);
    ready(reuse.run(&binding, args, &mut worker, &mut Emits(log.clone()), &host, 0))?;
    assert_eq!(worker.calls, [1000]);
    let pair = ["read", "emit"];
    assert_eq!(*log.lock().unwrap(), [&["emit"; 2][..], &pair, &pair, &pair, &pair].concat());
    Ok(())
}
