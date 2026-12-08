//! `by=` buckets (core-model §5) and the drivers' node traits (`Host`, `Reply`, `Sink`).

use crate::chain::Start;
pub(crate) use crate::chain::resumed;
use crate::engine::{self, Driver, InputSpec};
use crate::range::Range;
use arrow_array::{RecordBatch, UInt32Array};
use fg_logic::{ir::OpSpec, keys::bucket_key};
use fg_model::ids::{FileId, Key, TableId};
use fg_model::part::{ChainRecord, LinkRecord, ValueRecord};
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::wire::{Call, Init, Mark, Msg};
use fg_model::{Error, Result, formats::Loc};
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) const P: u32 = 256;

pub(crate) struct Buckets {
    spec: Spec,
    hosts: Vec<Arc<dyn Host>>,
    call_key: Key,
    by: String,
    block: i64,
    starts: BTreeMap<Key, Start>,
    ranges: BTreeMap<u32, Range>,
    wake: Option<Arc<tokio::sync::Notify>>,
    lazy: Option<crate::lazy_bucket::LazyBucket>,
    failed_cells: Arc<BTreeMap<u32, BTreeSet<u64>>>,
}

impl Buckets {
    pub fn new(
        spec: Spec,
        hosts: Vec<Arc<dyn Host>>,
        call_key: Key,
        by: &str,
        block: i64,
        starts: Vec<Start>,
    ) -> Buckets {
        let (starts, by) = (starts.into_iter().map(|s| (s.call_key, s)).collect(), by.to_owned());
        let (spec, ranges, wake, lazy, failed_cells) =
            (Spec { kind: ChainKind::Bucket, ..spec }, Default::default(), None, None, Default::default());
        Buckets { spec, hosts, call_key, by, block, starts, ranges, wake, lazy, failed_cells }
    }

    pub(crate) fn lazy(mut self, lazy: Option<crate::lazy_bucket::LazyBucket>) -> Buckets {
        (self.lazy = lazy, self).1
    }
    pub(crate) fn with_failed(mut self, f: Arc<BTreeMap<u32, BTreeSet<u64>>>) -> Buckets {
        (self.failed_cells = f, self).1
    }

    fn range(&mut self, b: u32) -> &mut Range {
        self.ranges.entry(b).or_insert_with(|| {
            let call_key = bucket_key(&self.call_key, b);
            let fresh = Start { call_key, block: self.block, ..Start::default() };
            let start = self.starts.remove(&call_key).unwrap_or(fresh);
            let host = self.hosts[b as usize % self.hosts.len()].clone();
            let mut r = Range::new(self.spec.clone(), host, start).with_failed(self.failed_cells.clone());
            (r.chain.bucket, r.by, r.wake) = (Some(b), Some(self.by.clone()), self.wake.clone());
            r
        })
    }

    fn open_stored(&mut self) {
        let stored = |b: &u32| self.starts.contains_key(&bucket_key(&self.call_key, *b));
        (0..P).filter(stored).collect::<Vec<_>>().into_iter().for_each(|b| _ = self.range(b));
    }

    /// Routes rows to their buckets in table order; an end reaches every started and stored bucket.
    pub async fn feed(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        let Event::Rows { input, batch, file } = ev else {
            self.open_stored();
            for r in self.ranges.values_mut() {
                r.feed(ev.clone(), sink).await?;
            }
            return Ok(());
        };
        let runs = crate::lazy_bucket::bucket_runs(&batch, &self.by)?;
        if let &[(b, 0, len)] = runs.as_slice()
            && len == batch.num_rows()
        {
            self.range(b).feed(Event::Rows { input, batch, file }, sink).await?;
        } else {
            let mut rows: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
            for (b, start, len) in runs {
                rows.entry(b).or_default().extend(start as u32..(start + len) as u32);
            }
            for (b, take) in rows {
                let batch = take_record_batch(&batch, &UInt32Array::from(take))?;
                self.range(b).feed(Event::Rows { input, batch, file }, sink).await?;
            }
        }
        Ok(())
    }

    pub async fn round(&mut self, sink: &mut dyn Sink) -> Result<()> {
        for r in self.ranges.values_mut() {
            r.round(sink).await?;
        }
        Ok(())
    }

    pub async fn finish(&mut self, sink: &mut dyn Sink) -> Result<()> {
        let mut keys: Vec<u32> = self.ranges.keys().copied().collect();
        keys.sort_by(|a, b| self.ranges[a].seen_pos().cmp(&self.ranges[b].seen_pos()).then(a.cmp(b)));
        for k in keys {
            self.ranges.get_mut(&k).expect("bucket").finish(sink).await?;
        }
        Ok(())
    }
}

impl Driver for Buckets {
    fn inputs(&self) -> Vec<InputSpec> {
        inputs(&self.spec)
    }
    fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        self.lazy.as_ref().map(|l| l.skips(table)).unwrap_or_default()
    }
    fn event<'a>(&'a mut self, ev: engine::Event, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        if self.lazy.is_some() {
            return Box::pin(async move {
                let lazy = self.lazy.as_mut().expect("lazy");
                let Some((dirty, live_files, batches)) = lazy.step(ev.msg).await? else { return Ok(()) };
                self.lazy = None;
                if !live_files.is_empty() {
                    sink.read(&live_files);
                }
                for b in &dirty {
                    if let Some(s) = self.starts.get_mut(&bucket_key(&self.call_key, *b)) {
                        s.from = 0;
                    }
                }
                let dep = live_files.first().copied().unwrap_or(FileId(0));
                for batch in batches {
                    self.feed(Event::Rows { input: 0, batch, file: dep }, sink).await?;
                }
                for b in dirty {
                    self.range(b).feed(Event::End { input: 0 }, sink).await?;
                }
                Ok(())
            });
        }
        let input = self.spec.streams.iter().position(|s| s.id == ev.table);
        match (&ev.msg, input, event(&self.spec, ev.clone())) {
            (Msg::Void(_) | Msg::Mark(Mark::Advanced(_)), Some(i), _) => Box::pin(async move {
                let adv = matches!(ev.msg, Msg::Mark(Mark::Advanced(_)));
                (!adv).then(|| self.open_stored());
                for r in self.ranges.values_mut() {
                    r.edge(i as u32, ev.msg.clone())?;
                    if adv {
                        r.rewind(sink).await?;
                    }
                }
                Ok(())
            }),
            (.., Some(ev)) => Box::pin(self.feed(ev, sink)),
            _ => Box::pin(std::future::ready(Ok(()))),
        }
    }
    fn round<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(Buckets::round(self, sink))
    }
    fn finish<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            Buckets::finish(self, sink).await?;
            futures::future::join_all(self.hosts.iter().map(|h| h.give_back())).await;
            sink.emit_voids().await?;
            sink.downstream(Msg::Mark(Mark::End)).await;
            Ok(())
        })
    }
    fn stealable(&self) -> bool {
        false
    }
    fn takes_marks(&self) -> bool {
        true
    }
    fn takes(&self) -> bool {
        self.ranges.values().all(Range::takes)
    }
    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        self.wake = Some(wake);
        true
    }
}

/// Worker calls on the op's slots and checkpoint blob reads.
pub(crate) trait Host: Send + Sync {
    fn call(&self, call: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>>;
    fn blob<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Result<Vec<u8>>>;
    fn actor(&self, _init: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        Box::pin(async { Err(Error::Invalid("actor streams need N-host's slots (request R9)".into())) })
    }
    fn give_back(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    fn rescan(&self, table: TableId) -> BoxStream<'static, Result<Msg>> {
        let e = Error::Invalid(format!("rescanning table {} needs the engine's feed (R7)", table.0));
        futures::stream::once(std::future::ready(Err(e))).boxed()
    }
}

/// One call's stream: `recv` yields replies, `None` after `Mark::End`, or an error when broken.
pub(crate) trait Reply: Send + Sync {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>>;
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>>;
    fn abandon(&self) {}
    fn broken(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn exited(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

impl Sink for engine::Sink {
    fn rows(&mut self, batch: RecordBatch) -> BoxFuture<'_, Result<Loc>> {
        let n = batch.num_rows() as u32;
        Box::pin(async move {
            self.emit_voids().await?;
            let batch = self.pack_batch(&batch).await?;
            let (file, row) = engine::Sink::yields(self, &batch).await?;
            self.downstream(Msg::Rows { batch: crate::sink::addressed((file, row), &batch)?, file }).await;
            Ok(Loc { file, row, n })
        })
    }
    fn blob(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(String, [u8; 16])>> {
        Box::pin(async move {
            let (hash, span) = self.checkpoint(bytes).await?;
            Ok((hash, fg_model::formats::blob_at(span)))
        })
    }
    fn put(&mut self, out: Out) {
        match out {
            Out::Void(f, offsets) => self.void_own(f, offsets),
            Out::Read(files) => engine::Sink::read(self, &files),
            Out::Link(r) => self.link(r),
            Out::Chain(r) => self.chain(r),
            Out::Value(r) => self.value(r),
            Out::Error(b) => self.error(b),
            Out::Calls(b) => self.call(b),
        }
    }
    fn commit(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.publish(fg_model::part::Round::Now).await?;
            self.settled().await
        })
    }
    fn due(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(engine::Sink::due(self))
    }
    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.publish(fg_model::part::Round::Interval))
    }
    fn landed(&mut self, reply: RecordBatch) -> BoxFuture<'_, Result<RecordBatch>> {
        Box::pin(async move {
            let Ok(i) = reply.schema().index_of("value") else { return Ok(reply) };
            let mut columns = reply.columns().to_vec();
            columns[i] = self.publisher.put_blobs(&self.store, columns[i].clone(), &self.puts).await?;
            if columns[i].to_data() == reply.column(i).to_data() {
                return Ok(reply);
            }
            self.publisher.land_pending().await?;
            self.settled().await?;
            Ok(RecordBatch::try_new(reply.schema(), columns)?)
        })
    }
}

pub(crate) fn inputs(spec: &Spec) -> Vec<InputSpec> {
    let one = |s: &Stream| InputSpec { table: s.id, ordered: true, columns: s.columns.clone() };
    spec.streams.iter().map(one).collect()
}

pub(crate) fn event(spec: &Spec, ev: engine::Event) -> Option<Event> {
    let input = spec.streams.iter().position(|s| s.id == ev.table)? as u32;
    match ev.msg {
        Msg::Rows { batch, file } => Some(Event::Rows { input, batch, file }),
        Msg::Mark(Mark::End) => Some(Event::End { input }),
        _ => None,
    }
}

impl Driver for Range {
    fn inputs(&self) -> Vec<InputSpec> {
        inputs(&self.spec)
    }
    fn event<'a>(&'a mut self, ev: engine::Event, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        let input = self.spec.streams.iter().position(|s| s.id == ev.table);
        match (&ev.msg, input, event(&self.spec, ev.clone())) {
            (Msg::Void(_) | Msg::Mark(Mark::Advanced(_)), Some(i), _) => Box::pin(async move {
                let adv = matches!(ev.msg, Msg::Mark(Mark::Advanced(_)));
                self.edge(i as u32, ev.msg)?;
                if adv { self.rewind(sink).await } else { Ok(()) }
            }),
            (.., Some(ev)) => Box::pin(self.feed(ev, sink)),
            _ => Box::pin(std::future::ready(Ok(()))),
        }
    }
    fn round<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(Range::round(self, sink))
    }
    fn finish<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            Range::finish(self, sink).await?;
            self.host.give_back().await;
            if self.spec.value.is_none() {
                sink.emit_voids().await?;
                sink.downstream(Msg::Mark(Mark::End)).await;
            }
            Ok(())
        })
    }
    fn stealable(&self) -> bool {
        false
    }
    fn takes_marks(&self) -> bool {
        true
    }
    fn done(&self) -> bool {
        self.status != ChainStatus::Open
    }
    fn resumed(&self) -> bool {
        self.chain.k > 0
    }
    fn idle(&self) -> bool {
        !self.spec.streams.is_empty() || self.status != ChainStatus::Open
    }
    fn takes(&self) -> bool {
        Range::takes(self)
    }
    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        self.wake = Some(wake);
        true
    }
}

/// What the call sinks (rows, blobs, records, and commit/flush signals).
pub(crate) trait Sink: Send {
    fn rows(&mut self, batch: RecordBatch) -> BoxFuture<'_, Result<Loc>>;
    fn blob(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(String, [u8; 16])>>;
    fn put(&mut self, out: Out);
    fn commit(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn due(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn landed(&mut self, reply: RecordBatch) -> BoxFuture<'_, Result<RecordBatch>> {
        Box::pin(std::future::ready(Ok(reply)))
    }
}

#[derive(Debug)]
pub(crate) enum Out {
    Void(FileId, Vec<u32>),
    Read(Vec<FileId>),
    Link(LinkRecord),
    Chain(ChainRecord),
    Value(ValueRecord),
    Error(RecordBatch),
    Calls(RecordBatch),
}

#[derive(Clone, Debug)]
pub(crate) enum Event {
    Rows { input: u32, batch: RecordBatch, file: FileId },
    End { input: u32 },
}

#[derive(Clone, Debug)]
pub(crate) struct Stream {
    pub param: String,
    pub table: String,
    pub id: TableId,
    pub columns: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct Spec {
    pub op: OpSpec,
    pub kind: ChainKind,
    pub streams: Vec<Stream>,
    pub args: RecordBatch,
    pub read_version: u64,
    pub value: Option<String>,
    pub key: String,
    pub retries: u32,
    pub refresh: bool,
}
