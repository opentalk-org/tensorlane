//! Multi-pass stream forwarding and overflow hashing for `Range` and per-row/1→N calls.
use super::{HOLD, Range};
use crate::chain::Event;
use crate::range::Reply;
use arrow_array::{ArrayRef, RecordBatch, builder::FixedSizeBinaryBuilder, cast::AsArray};
use arrow_schema::{Field, Schema};
use fg_model::ids::{Domain, Key, Pos};
use fg_model::wire::{Input, Mark, Msg};
use fg_model::{Error, Result};
use futures::stream::{BoxStream, StreamExt};
use rayon::prelude::*;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
impl Range {
    pub(crate) fn takes(&self) -> bool {
        self.spec.streams.len() > 1 || self.run.as_ref().is_none_or(|r| r.waiting.is_empty())
    }

    pub(super) fn unseen(&mut self, input: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let pos = crate::chain::positions(batch)?;
        let below = |at: Option<&Pos>| at.map_or(0, |s| pos.iter().take_while(|p| *p <= s).count());
        let skip = below(self.seen.get(&input));
        if skip > below(self.chain.after().get(&input)) && !self.replayed.contains(&input) && skip < pos.len()
        {
            let table = &self.spec.streams[input as usize].table;
            return Err(Error::Invalid(format!("rows of {table} arrived out of table order")));
        }
        if let Some(last) = pos.last().filter(|_| skip < pos.len()) {
            self.seen.insert(input, last.clone());
        }
        Ok(batch.slice(skip, batch.num_rows() - skip))
    }

    pub(super) async fn pass(&mut self, i: u32) -> Result<()> {
        let run = self.run.as_mut().expect("a running call");
        let (n, skip) = match (run.passes.get(&i), self.mark.get(&i)) {
            (Some(&n), _) if self.ended.contains(&i) => (n + 1, 0),
            (Some(_), _) => {
                return Err(Error::Invalid(format!("a second pass over input {i} before it ended")));
            }
            (None, Some(&(n, read))) if n > 0 => (n, read),
            (None, _) => (0, 0),
        };
        if run.passes.insert(i, n).is_none() && n == 0 {
            return Ok(());
        }
        let mut read = run.read.clone();
        read.iter_mut().skip(i as usize).take(1).for_each(|r| *r = u64::MAX);
        self.hash(&read).await?;
        let (s, run) = (&self.spec.streams[i as usize], self.run.as_mut().expect("a running call"));
        run.tasks.push(forward(
            self.host.rescan(s.id),
            run.call.clone(),
            run.weak.clone(),
            (s.clone(), n, skip),
        ));
        Ok(())
    }

    pub(super) async fn consume(&mut self, read: Option<Vec<u64>>) -> Result<()> {
        let Some(run) = &mut self.run else { return Ok(()) };
        run.read = read.unwrap_or(std::mem::take(&mut run.read));
        let read = run.read.clone();
        self.hash(&read).await
    }

    pub(super) fn keep(&mut self, ev: &Event) -> Result<()> {
        let Some(run) = &mut self.run else { return Ok(()) };
        let ev = match ev {
            Event::Rows { input, batch, file } => {
                let pos = batch
                    .schema()
                    .index_of("_pos")
                    .map_err(|e| Error::Invalid(format!("a chain input needs {e}")))?;
                let ps = Pos::from_arrow(batch.column(pos).as_list::<i32>())?;
                let batch = RecordBatch::try_from_iter([
                    ("_pos", Arc::new(Pos::to_arrow(&ps)) as ArrayRef),
                    ("__fg_h", row_stamps(batch)?),
                ])?;
                Event::Rows { input: *input, batch, file: *file }
            }
            ev => ev.clone(),
        };
        let (Event::Rows { input, .. } | Event::End { input }) = ev;
        match (run.over.get_mut(&input), &ev) {
            (Some(o), Event::End { .. }) => o.ended = true,
            (Some(o), Event::Rows { batch, .. }) => o.dropped += batch.num_rows() as u64,
            (None, Event::Rows { batch, .. }) if run.bytes + size(&ev) > self.hold => {
                let from = crate::chain::positions(batch)?.into_iter().next().unwrap_or_default();
                run.over.insert(
                    input,
                    Over { from, dropped: batch.num_rows() as u64, ended: false, rows: None, head: None },
                );
            }
            (None, _) => (run.bytes += size(&ev), run.sent.push_back(ev)).1,
        }
        Ok(())
    }

    async fn hash(&mut self, read: &[u64]) -> Result<()> {
        let Some(run) = &mut self.run else { return Ok(()) };
        run.sent = self.chain.consume(std::mem::take(&mut run.sent), &mut run.taken, read)?;
        run.bytes = run.sent.iter().map(size).sum();
        let over: Vec<u32> = run.over.keys().copied().collect();
        for i in over {
            let kept =
                |e: &Event| matches!(e, Event::Rows { input, .. } | Event::End { input } if *input == i);
            if run.sent.iter().any(kept) {
                continue;
            }
            let (o, taken) =
                (run.over.get_mut(&i).expect("an input past the hold"), run.taken.entry(i).or_default());
            let mut want =
                read.get(i as usize).map_or(o.dropped, |&r| r.saturating_sub(*taken).min(o.dropped));
            let s = &self.spec.streams[i as usize];
            let rows = o.rows.get_or_insert_with(|| self.host.rescan(s.id));
            while want > 0 {
                let batch = match o.head.take() {
                    Some(b) => b,
                    None => match rows.next().await.transpose()? {
                        Some(Msg::Rows { batch, .. }) => {
                            let pos = crate::chain::positions(&batch)?;
                            let skip = pos.iter().take_while(|p| **p < o.from).count();
                            batch.slice(skip, batch.num_rows() - skip)
                        }
                        Some(_) => continue,
                        None => {
                            return Err(Error::Failed(format!(
                                "{} lost live rows read past {} MiB",
                                s.table,
                                HOLD >> 20
                            )));
                        }
                    },
                };
                let n = (want as usize).min(batch.num_rows());
                self.chain.read(i, &batch.slice(0, n))?;
                o.head = (n < batch.num_rows()).then(|| batch.slice(n, batch.num_rows() - n));
                (want, *taken, o.dropped) = (want - n as u64, *taken + n as u64, o.dropped - n as u64);
            }
            let seen = read.get(i as usize).is_none_or(|&r| r > *taken);
            if o.dropped == 0 && (!o.ended || seen) {
                if o.ended {
                    self.chain.end(i);
                }
                run.over.remove(&i);
            }
        }
        Ok(())
    }

    pub(super) fn unread(&self) -> Option<VecDeque<Event>> {
        let Some(run) = self.run.as_ref().filter(|r| !r.sent.is_empty() || !r.over.is_empty()) else {
            return Some(VecDeque::new());
        };
        let (held, _) = self.held.as_ref().filter(|_| run.over.is_empty())?;
        let mut skip: BTreeMap<u32, usize> = BTreeMap::new();
        for (ev, by) in held.iter().map(|e| (e, 1)).chain(run.sent.iter().map(|e| (e, -1))) {
            if let Event::Rows { input, batch, .. } = ev {
                let n = skip.entry(*input).or_default();
                *n = (*n as isize + by * batch.num_rows() as isize) as usize;
            }
        }
        let ended = |i: u32| run.sent.iter().any(|e| matches!(e, Event::End { input } if *input == i));
        let mut out = VecDeque::new();
        for ev in held {
            match ev {
                Event::Rows { input, batch, file } => {
                    let n = skip.get_mut(input).expect("counted");
                    let k = (*n).min(batch.num_rows());
                    *n -= k;
                    if k < batch.num_rows() {
                        out.push_back(Event::Rows {
                            input: *input,
                            batch: batch.slice(k, batch.num_rows() - k),
                            file: *file,
                        });
                    }
                }
                Event::End { input } if ended(*input) => out.push_back(ev.clone()),
                Event::End { .. } => {}
            }
        }
        Some(out)
    }
}

pub(super) struct Over {
    from: Pos,
    dropped: u64,
    ended: bool,
    rows: Option<BoxStream<'static, Result<Msg>>>,
    head: Option<RecordBatch>,
}

pub(super) fn size(ev: &Event) -> usize {
    if let Event::Rows { batch, .. } = ev { batch.get_array_memory_size() } else { 0 }
}

pub(super) fn reader(
    reader: Arc<dyn Reply>,
    tx: mpsc::Sender<Result<Option<Msg>>>,
    wake: Option<Arc<tokio::sync::Notify>>,
    timeout_ms: Option<u64>,
) -> AbortHandle {
    let limit = timeout_ms.map(std::time::Duration::from_millis);
    let deadline = limit.map(|t| tokio::time::Instant::now() + t);
    tokio::spawn(async move {
        let mut end = false;
        while !end {
            let msg = match (limit, deadline) {
                (Some(t), Some(until)) => match tokio::time::timeout_at(until, reader.recv()).await {
                    Ok(msg) => msg,
                    Err(_) => {
                        reader.abandon();
                        Ok(Some(Msg::Error {
                            type_name: "TimeoutError".into(),
                            message: format!("the call ran over its timeout of {t:?}"),
                            traceback: String::new(),
                        }))
                    }
                },
                _ => reader.recv().await,
            };
            end = !matches!(msg, Ok(Some(ref m)) if !matches!(m, Msg::Error { .. }));
            end |= tx.send(msg).await.is_err();
            wake.iter().for_each(|w| w.notify_one());
        }
    })
    .abort_handle()
}

pub(crate) struct Feeds {
    pub(crate) streams: Vec<crate::bucket::Stream>,
    pub(crate) store: fg_store::objstore::Store,
    pub(crate) lease: Arc<crate::engine::Lease>,
}

type Read = Result<Option<Msg>>;

pub(crate) struct Fed {
    feeds: Arc<Feeds>,
    passes: std::sync::Mutex<(BTreeMap<String, u32>, Vec<AbortHandle>)>,
    errors: (mpsc::Sender<Read>, tokio::sync::Mutex<mpsc::Receiver<Read>>),
}

impl Fed {
    pub(crate) fn new(feeds: Arc<Feeds>) -> Fed {
        let (tx, rx) = mpsc::channel(1);
        Fed { feeds, passes: Default::default(), errors: (tx, rx.into()) }
    }

    pub(crate) fn pass(&self, param: &str, call: Arc<dyn Reply>) -> Result<()> {
        let s = self.feeds.streams.iter().find(|s| s.param == param);
        let s = s.ok_or_else(|| Error::Invalid(format!("no stream parameter {param}")))?.clone();
        let spec = crate::engine::InputSpec { table: s.id, ordered: true, columns: s.columns.clone() };
        let rows = crate::feed::Rescan::new(self.feeds.store.clone(), self.feeds.lease.clone(), &spec, false);
        let mut passes = self.passes.lock().unwrap();
        let n = *passes.0.entry(s.param.clone()).and_modify(|n| *n += 1).or_default();
        passes.1.push(forward(rows.pass(), call, self.errors.0.downgrade(), (s, n, 0)));
        Ok(())
    }

    pub(crate) async fn failed(&self) -> Error {
        match self.errors.1.lock().await.recv().await {
            Some(Err(e)) => e,
            _ => std::future::pending().await,
        }
    }
}

impl Drop for Fed {
    fn drop(&mut self) {
        self.passes.get_mut().unwrap().1.iter().for_each(AbortHandle::abort);
    }
}

impl Reply for fg_link::Stream {
    fn send(&self, m: Msg) -> futures::future::BoxFuture<'_, Result<()>> {
        Box::pin(fg_link::Stream::send(self, m))
    }
    fn recv(&self) -> futures::future::BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(fg_link::Stream::recv(self))
    }
}

fn forward(
    mut rows: BoxStream<'static, Result<Msg>>,
    call: Arc<dyn Reply>,
    replies: mpsc::WeakSender<Result<Option<Msg>>>,
    (stream, pass, skip): (crate::bucket::Stream, u32, u64),
) -> AbortHandle {
    let task = async move {
        let mut skip = skip as usize;
        while let Some(msg) = rows.next().await {
            let (end, body) = match msg {
                Ok(Msg::Rows { batch, .. }) => {
                    let n = skip.min(batch.num_rows());
                    skip -= n;
                    (false, stream.worker_rows(batch.slice(n, batch.num_rows() - n)))
                }
                Ok(Msg::Mark(Mark::End)) => (true, Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))),
                Ok(_) => continue,
                Err(e) => (false, Err(e)),
            };
            let body = match body {
                Ok(body) => body,
                Err(e) => {
                    if let Some(tx) = replies.upgrade() {
                        drop(tx.send(Err(e)).await);
                    }
                    return;
                }
            };
            let input = Input { param: stream.param.clone(), pass, end, body };
            if (end || input.body.num_rows() > 0) && call.send(Msg::Input(input)).await.is_err() {
                return;
            }
        }
    };
    tokio::spawn(task).abort_handle()
}

impl crate::bucket::Stream {
    pub(crate) fn worker_rows(&self, body: RecordBatch) -> Result<RecordBatch> {
        let schema = body.schema();
        let keep =
            |f: &&Arc<Field>| !(f.name() == "_pos" || f.name() == "_rowaddr" || f.name().starts_with("__fg"));
        Ok(match &self.columns[..] {
            _ if body.num_columns() == 0 => body,
            [c] => RecordBatch::try_from_iter([("value", body.column(schema.index_of(c)?).clone())])?,
            _ => {
                let at = schema.fields().iter().filter(keep).map(|f| schema.index_of(f.name()));
                body.project(&at.collect::<std::result::Result<Vec<_>, _>>()?)?
            }
        })
    }
}

pub(crate) fn row_stamps(batch: &RecordBatch) -> Result<ArrayRef> {
    let (raw, schema) = (crate::chain::column(batch, "__fg_h")?, batch.schema());
    let mut cols: Vec<(&str, usize)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !f.name().starts_with('_'))
        .map(|(i, f)| (f.name().as_str(), i))
        .collect();
    if cols.is_empty() {
        return Ok(raw.clone());
    }
    cols.sort_by_key(|(n, _)| *n);
    let keys = cols
        .iter()
        .map(|(_, i)| fg_logic::keys::value_keys(batch.column(*i).as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let (stamps, n) = (raw.as_fixed_size_binary(), batch.num_rows());
    if n >= 4096 {
        let mut buf = vec![0u8; n * 16];
        buf.par_chunks_mut(16).enumerate().for_each(|(r, dst)| {
            let mut parts: Vec<&[u8]> = Vec::with_capacity(keys.len() + 1);
            parts.push(stamps.value(r));
            parts.extend(keys.iter().map(|k| k[r].0.as_slice()));
            dst.copy_from_slice(&Key::derive(Domain::Stamp, &parts).0);
        });
        return Ok(Arc::new(arrow_array::FixedSizeBinaryArray::try_new(
            16,
            lance::deps::datafusion::arrow::buffer::Buffer::from_vec(buf),
            None,
        )?));
    }
    let (mut out, mut parts) = (FixedSizeBinaryBuilder::with_capacity(n, 16), vec![]);
    for r in 0..n {
        parts.clear();
        parts.push(stamps.value(r));
        parts.extend(keys.iter().map(|k| k[r].0.as_slice()));
        out.append_value(Key::derive(Domain::Stamp, &parts).0)?;
    }
    Ok(Arc::new(out.finish()))
}
impl Range {
    pub async fn finish(&mut self, sink: &mut dyn super::Sink) -> Result<()> {
        self.close(sink).await?;
        while self.running() {
            self.replies(sink, Some(u32::MAX)).await?;
        }
        Ok(())
    }
    pub(crate) async fn close(&mut self, sink: &mut dyn super::Sink) -> Result<()> {
        for i in 0..self.spec.streams.len() as u32 {
            if !self.ended.contains(&i) {
                self.feed(Event::End { input: i }, sink).await?;
            }
        }
        self.round(sink).await
    }
}
