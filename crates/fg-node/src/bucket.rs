//! `by=` buckets (core-model §5): each row goes to bucket `hash(by value) mod P`, decided per row
//! (shards are never assumed aligned). Each bucket is its own chain (call key
//! `keys::bucket_key(call, b)`), started at its own decision, positioned `[input pos of the last
//! row read] ++ [bucket, i]` and never cut off early: its positions come from its input, so a
//! restart voids everything above the restart link. P is fixed, so keys never depend on the
//! worker count; bucket b runs on process `b mod count`.
//!
//! Also the drivers' side of the node: the worker calls they make (`Host`, `Reply`) and how
//! N-cell's engine feeds them (`Driver`, `engine::Sink`).

use crate::chain::{Start, column};
use crate::engine::{self, Driver, InputSpec};
use crate::range::Range;
use arrow_array::{Array, ArrayRef, LargeBinaryArray, RecordBatch, UInt32Array, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use fg_logic::ir::OpSpec;
use fg_logic::keys::{bucket_key, value_keys};
use fg_logic::loops::bucket_of;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::part::{ChainRecord, LinkRecord, ValueRecord};
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::wire::{Call, Init, Mark, Msg};
use fg_model::{Error, Result, formats::Loc};
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Buckets per `by=` call.
pub(crate) const P: u32 = 64;

/// The buckets of one `by=` call; a bucket starts on its first row.
pub(crate) struct Buckets {
    spec: Spec,
    /// Bucket b's calls run on process b mod their number (core-model §5).
    hosts: Vec<Arc<dyn Host>>,
    call_key: Key,
    by: String,
    block: i64,
    /// Stored decisions by bucket call key.
    starts: BTreeMap<Key, Start>,
    ranges: BTreeMap<u32, Range>,
    wake: Option<Arc<tokio::sync::Notify>>,
}

impl Buckets {
    /// `starts` are the decisions of buckets with stored links; the others start fresh in `block`.
    pub fn new(
        spec: Spec,
        hosts: Vec<Arc<dyn Host>>,
        call_key: Key,
        by: &str,
        block: i64,
        starts: Vec<Start>,
    ) -> Buckets {
        let starts = starts.into_iter().map(|s| (s.call_key, s)).collect();
        let (spec, by, ranges) = (Spec { kind: ChainKind::Bucket, ..spec }, by.to_owned(), BTreeMap::new());
        Buckets { spec, hosts, call_key, by, block, starts, ranges, wake: None }
    }

    fn range(&mut self, b: u32) -> &mut Range {
        self.ranges.entry(b).or_insert_with(|| {
            let call_key = bucket_key(&self.call_key, b);
            let fresh = Start { call_key, block: self.block, ..Start::default() };
            let start = self.starts.remove(&call_key).unwrap_or(fresh);
            let host = self.hosts[b as usize % self.hosts.len()].clone();
            let mut r = Range::new(self.spec.clone(), host, start);
            (r.chain.bucket, r.wake) = (Some(b), self.wake.clone());
            r
        })
    }

    /// Routes rows to their buckets in table order; an end reaches every started bucket, and every
    /// stored one: a bucket whose rows all left the input restarts on its end, voiding its rows.
    pub async fn feed(&mut self, ev: Event, sink: &mut dyn Sink) -> Result<()> {
        let Event::Rows { input, batch, file } = ev else {
            let stored = |b: &u32| self.starts.contains_key(&bucket_key(&self.call_key, *b));
            for b in (0..P).filter(stored).collect::<Vec<_>>() {
                self.range(b);
            }
            for r in self.ranges.values_mut() {
                r.feed(ev.clone(), sink).await?;
            }
            return Ok(());
        };
        let mut rows: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
        for (i, k) in value_keys(column(&batch, &self.by)?)?.iter().enumerate() {
            rows.entry(bucket_of(k, P)).or_default().push(i as u32);
        }
        for (b, take) in rows {
            let batch: RecordBatch = take_record_batch(&batch, &UInt32Array::from(take))?;
            self.range(b).feed(Event::Rows { input, batch, file }, sink).await?;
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
        for r in self.ranges.values_mut() {
            r.finish(sink).await?;
        }
        Ok(())
    }
}

impl Driver for Buckets {
    fn inputs(&self) -> Vec<InputSpec> {
        inputs(&self.spec)
    }
    fn event<'a>(&'a mut self, ev: engine::Event, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        match event(&self.spec, ev) {
            Some(ev) => Box::pin(self.feed(ev, sink)),
            None => Box::pin(std::future::ready(Ok(()))),
        }
    }
    fn round<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(Buckets::round(self, sink))
    }
    /// Finishes the call, then ends the output edge for live readers.
    fn finish<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            Buckets::finish(self, sink).await?;
            futures::future::join_all(self.hosts.iter().map(|h| h.give_back())).await;
            sink.downstream(Msg::Mark(Mark::End)).await;
            Ok(())
        })
    }
    fn stealable(&self) -> bool {
        false
    }
    fn takes(&self) -> bool {
        self.ranges.values().all(Range::takes)
    }
    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        self.wake = Some(wake);
        true
    }
}

/// Calls on the op's slots (N-host `Slots::call`), and checkpoint bytes by blob hash.
pub(crate) trait Host: Send + Sync {
    fn call(&self, call: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>>;
    fn blob<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Result<Vec<u8>>>;
    /// Opens an actor stream on a slot and sends `init` on it (request R9).
    fn actor(&self, _init: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        Box::pin(async { Err(Error::Invalid("actor streams need N-host's slots (request R9)".into())) })
    }
    /// Gives its idle workers to the node's pool, once its driver finished.
    fn give_back(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    /// A pass over input `table` from its start: its rows at the lease version, then `Mark::End`.
    fn rescan(&self, table: TableId) -> BoxStream<'static, Result<Msg>> {
        let e = Error::Invalid(format!("rescanning table {} needs the engine's feed (R7)", table.0));
        futures::stream::once(std::future::ready(Err(e))).boxed()
    }
}

/// One call's stream: `recv` gives replies, `None` after `Mark::End`, an error when it broke.
pub(crate) trait Reply: Send + Sync {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>>;
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>>;
    /// Completes once the stream broke while idle (a rank group's member died, `ranks::Group`).
    fn broken(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
    /// Completes once the stream's process exited, whether or not the stream noticed.
    fn exited(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

impl Sink for engine::Sink {
    fn rows(&mut self, batch: RecordBatch) -> BoxFuture<'_, Result<Loc>> {
        let n = batch.num_rows() as u32;
        Box::pin(async move {
            let (file, row) = engine::Sink::yields(self, &batch).await?;
            self.downstream(Msg::Rows { batch: crate::sink::addressed((file, row), &batch)?, file }).await;
            Ok(Loc { file, row, n })
        })
    }
    fn blob(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(String, [u8; 16])>> {
        let len = bytes.len() as u64;
        Box::pin(async move {
            let (hash, pack) = self.checkpoint(bytes).await?;
            Ok((hash, fg_model::formats::blob_at(fg_model::formats::Span { pack, off: 0, len })))
        })
    }
    fn put(&mut self, out: Out) {
        match out {
            Out::Void(f, offsets) => self.void(f, offsets),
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
            self.settled().await?;
            Ok(RecordBatch::try_new(reply.schema(), columns)?)
        })
    }
}

/// The engine inputs of a call: its stream tables, in `_pos` order.
pub(crate) fn inputs(spec: &Spec) -> Vec<InputSpec> {
    let input = |s: &Stream| InputSpec { table: s.id, ordered: true, columns: s.columns.clone() };
    spec.streams.iter().map(input).collect()
}

/// An engine event as an input event of `spec`'s streams; voids and marks other than the end
/// are dropped.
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
            (Msg::Void(_) | Msg::Mark(Mark::Advanced(_)), Some(i), _) => {
                Box::pin(std::future::ready(self.edge(i as u32, ev.msg)))
            }
            (.., Some(ev)) => Box::pin(self.feed(ev, sink)),
            _ => Box::pin(std::future::ready(Ok(()))),
        }
    }
    fn round<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(Range::round(self, sink))
    }
    /// Finishes the call, then ends the output edge for live readers; a value's call writes none.
    fn finish<'a>(&'a mut self, sink: &'a mut engine::Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            Range::finish(self, sink).await?;
            self.host.give_back().await;
            if self.spec.value.is_none() {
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
    /// An open source (no inputs) is never idle, started or not: finishing would wait out its call.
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

/// `args` with `__fg_resume`, the bytes of checkpoint blob `state`, when there is one.
pub(crate) async fn resumed(args: &RecordBatch, host: &dyn Host, state: Option<&str>) -> Result<RecordBatch> {
    let Some(hash) = state else { return Ok(args.clone()) };
    let bytes = host.blob(hash).await?;
    let mut fields = args.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("__fg_resume", DataType::LargeBinary, false)));
    let resume: ArrayRef = Arc::new(LargeBinaryArray::from_vec(vec![&bytes[..]]));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), [args.columns(), &[resume]].concat())?)
}

/// What the call sinks: N-cell's `engine::Sink`, whose checkpoint blobs publish before they land.
pub(crate) trait Sink: Send {
    /// Writes yielded rows; returns where they landed.
    fn rows(&mut self, batch: RecordBatch) -> BoxFuture<'_, Result<Loc>>;
    /// Packs `bytes` as a blob that publishes before its PUT lands (O-R9); returns its hash and
    /// where it sits.
    fn blob(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(String, [u8; 16])>>;
    fn put(&mut self, out: Out);
    /// Publishes what the sink holds as a part and waits until it is committed.
    fn commit(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    /// The next commit interval (cancel safe), for a driver that runs outside the engine's
    /// stages (an actor): it then `flush`es what the sink holds.
    fn due(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    /// `reply` with the blobs its worker put packed and landed, so its reader finds them.
    fn landed(&mut self, reply: RecordBatch) -> BoxFuture<'_, Result<RecordBatch>> {
        Box::pin(std::future::ready(Ok(reply)))
    }
}

/// What a driver sinks besides rows and blobs.
#[derive(Debug)]
pub(crate) enum Out {
    Void(FileId, Vec<u32>),
    /// Files read live: the next part depends on them.
    Read(Vec<FileId>),
    Link(LinkRecord),
    Chain(ChainRecord),
    Value(ValueRecord),
    Error(RecordBatch),
    Calls(RecordBatch),
}

/// An input event, by input number (an index into `Spec.streams`).
#[derive(Clone, Debug)]
pub(crate) enum Event {
    /// Rows with `_pos` and `__fg_h`, from `file`.
    Rows {
        input: u32,
        batch: RecordBatch,
        file: FileId,
    },
    End {
        input: u32,
    },
}

/// A stream parameter and the table it reads.
#[derive(Clone, Debug)]
pub(crate) struct Stream {
    pub param: String,
    pub table: String,
    pub id: TableId,
    pub columns: Vec<String>,
}

/// What one Range call runs.
#[derive(Clone, Debug)]
pub(crate) struct Spec {
    pub op: OpSpec,
    pub kind: ChainKind,
    /// In `Call.streams` order.
    pub streams: Vec<Stream>,
    /// One row of the other arguments.
    pub args: RecordBatch,
    pub read_version: u64,
    pub value: Option<String>, // the Value a returning call stores, if any
    pub key: String,           // `key=`: the yielded field taken as `_id`
    pub retries: u32,
    /// `refresh=` names the op: the first stored link is recomputed, not checked for a hit.
    pub refresh: bool,
}

/// The bytes of a checkpoint body `[state: large_binary]` (or `binary`).
pub(crate) fn state(body: &RecordBatch) -> Result<Vec<u8>> {
    let col = column(body, "state")?;
    let bytes = match col.data_type() {
        DataType::LargeBinary => col.as_binary::<i64>().iter().next().flatten(),
        DataType::Binary => col.as_binary::<i32>().iter().next().flatten(),
        _ => None,
    };
    bytes.map(<[u8]>::to_vec).ok_or_else(|| Error::Invalid("a checkpoint is one binary state".into()))
}
