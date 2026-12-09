//! `count=N` rank dealing, `Once` host, `Quiet` sink, and actor rank stream monitoring.

use crate::bucket::{self, Host, Out, Reply};
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::range::Range;
use arrow_array::{Array, RecordBatch, UInt32Array, cast::AsArray};
use fg_model::formats::Loc;
use fg_model::ids::{FileId, GenId, TableId};
use fg_model::lease::Follower;
use fg_model::wire::{Call, Init, Msg, Return};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;

pub(crate) struct Ranks {
    pub(crate) here: Vec<(u32, Range)>,
    pub(crate) there: Vec<(u32, BTreeMap<TableId, mpsc::Sender<Msg>>)>,
    pub(crate) n: u32,
    pub(crate) next: u64,
    pub(crate) wake: Arc<Notify>,
}

impl Ranks {
    pub(crate) fn new(mut here: Vec<(u32, Range)>, lease: &crate::engine::Lease, n: u32) -> Ranks {
        let wake = Arc::new(Notify::new());
        here.iter_mut().enumerate().for_each(|(i, r)| {
            r.1.wake = Some(wake.clone());
            r.1.defer_yields = i > 0;
        });
        let tables: Vec<TableId> = here[0].1.spec.streams.iter().map(|s| s.id).collect();
        let edges =
            |f: &Follower| tables.iter().map(|&t| (t, edge((lease.generation, t), f.clone()))).collect();
        let there = lease.region.deal.iter().enumerate().skip(1).map(|(r, f)| (r as u32, edges(f))).collect();
        Ranks { here, there, n, next: 0, wake }
    }
}

fn edge(at: (GenId, TableId), f: Follower) -> mpsc::Sender<Msg> {
    let ((tx, rows), (set, sets), (out, _)) = (mpsc::channel(64), mpsc::channel(1), mpsc::channel(1));
    drop(set.try_send(vec![f]));
    tokio::spawn(crate::upload::push(at, Arc::new(crate::upload::dial), rows, sets, out));
    tx
}

impl Driver for Ranks {
    fn inputs(&self) -> Vec<InputSpec> {
        Driver::inputs(&self.here[0].1)
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let Msg::Rows { batch, file } = &ev.msg else {
                for r in &mut self.here {
                    Driver::event(&mut r.1, ev.clone(), sink).await?;
                }
                return Ok(());
            };
            let (j, n) = (self.next, self.n as u64);
            self.next += batch.num_rows() as u64;
            let mine = |r: u32| {
                let mine = (0..batch.num_rows() as u64).filter(|i| (j + i) % n == r as u64).map(|i| i as u32);
                Ok::<_, Error>(Msg::Rows {
                    batch: take_record_batch(batch, &UInt32Array::from_iter_values(mine))?,
                    file: *file,
                })
            };
            for (r, range) in &mut self.here {
                Driver::event(range, Event { table: ev.table, msg: mine(*r)? }, sink).await?;
            }
            for (r, edges) in &self.there {
                let gone = || Error::Transient(format!("rank {r}'s edge closed"));
                edges.get(&ev.table).ok_or_else(gone)?.send(mine(*r)?).await.map_err(|_| gone())?;
            }
            Ok(())
        })
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for r in &mut self.here {
                r.1.round(sink).await?;
            }
            Ok(())
        })
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.there.clear();
            for r in &mut self.here {
                r.1.close(sink).await?;
            }
            loop {
                let mut running = false;
                for r in &mut self.here {
                    r.1.defer_yields = running;
                    r.1.replies(sink, None).await?;
                    running |= r.1.running();
                }
                if !running {
                    break;
                }
                self.wake.notified().await;
            }
            let hosts: Vec<_> = self.here.iter().map(|r| r.1.host.clone()).collect();
            for h in hosts {
                h.give_back().await;
            }
            sink.downstream(Msg::Mark(fg_model::wire::Mark::End)).await;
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
        self.here.iter().all(|r| r.1.status != fg_model::record::ChainStatus::Open)
    }
    fn takes(&self) -> bool {
        self.here.iter().all(|r| r.1.takes())
    }
    fn wake_on(&mut self, wake: Arc<Notify>) -> bool {
        self.here.iter_mut().for_each(|r| r.1.wake = Some(wake.clone()));
        (self.wake = wake, true).1
    }
}

pub(crate) fn dealt(lease: &crate::engine::Lease) -> bool {
    lease.region.rank.is_some_and(|r| r.0 > 0) && !lease.region.deal.is_empty()
}

pub(crate) fn follow_dealer(
    lease: &crate::engine::Lease,
    tables: &[TableId],
) -> Option<crate::engine::Lease> {
    let dealer = lease.region.deal.first().filter(|_| dealt(lease))?;
    let producers = vec![(dealer.generation, dealer.addr.clone())];
    let input = |&table| fg_model::lease::LiveInput { table, ordered: false, producers: producers.clone() };
    Some(crate::engine::Lease { inputs: tables.iter().map(input).collect(), ..lease.clone() })
}

impl Reply for crate::procs::CallStream {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>> {
        Box::pin(crate::procs::CallStream::send(self, m))
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(crate::procs::CallStream::recv(self))
    }
    fn abandon(&self) {
        crate::procs::CallStream::lose_now(self);
    }
    fn exited(&self) -> BoxFuture<'_, ()> {
        Box::pin(crate::procs::CallStream::exited(self))
    }
}

pub(crate) struct Once(pub(crate) Arc<dyn Host>, pub(crate) AtomicBool);

impl Host for Once {
    fn call(&self, call: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0.call(call)
    }
    fn blob<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        self.0.blob(hash)
    }
    fn rescan(&self, table: TableId) -> BoxStream<'static, Result<Msg>> {
        self.0.rescan(table)
    }
    fn actor(&self, init: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        match self.1.swap(true, Relaxed) {
            false => {
                Box::pin(async move { Ok(Box::new(Group::new(self.0.actor(init).await?)) as Box<dyn Reply>) })
            }
            true => Box::pin(std::future::ready(Err(Error::Transient("a rank of the actor died".into())))),
        }
    }
}

pub(crate) struct Quiet<'a>(pub(crate) &'a mut dyn bucket::Sink);

impl bucket::Sink for Quiet<'_> {
    fn rows(&mut self, batch: RecordBatch) -> BoxFuture<'_, Result<Loc>> {
        Box::pin(std::future::ready(Ok(Loc { file: FileId(0), row: 0, n: batch.num_rows() as u32 })))
    }
    fn blob(&mut self, _: Vec<u8>) -> BoxFuture<'_, Result<(String, [u8; 16])>> {
        Box::pin(std::future::ready(Ok((String::new(), [0; 16]))))
    }
    fn put(&mut self, _: Out) {}
    fn commit(&mut self) -> BoxFuture<'_, Result<()>> {
        self.0.commit()
    }
    fn due(&mut self) -> BoxFuture<'_, ()> {
        self.0.due()
    }
    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.0.flush()
    }
    fn landed(&mut self, reply: RecordBatch) -> BoxFuture<'_, Result<RecordBatch>> {
        self.0.landed(reply)
    }
}

struct Group {
    rank: Arc<dyn Reply>,
    replies: tokio::sync::Mutex<mpsc::Receiver<Result<Option<Msg>>>>,
    dead: Arc<watch::Sender<bool>>,
    reader: JoinHandle<()>,
}

impl Group {
    fn new(opened: Box<dyn Reply>) -> Group {
        let (rank, (tx, replies)) = (Arc::<dyn Reply>::from(opened), mpsc::channel(crate::actor::CALLS));
        let (read, dead) = (rank.clone(), Arc::new(watch::Sender::new(false)));
        let gone = dead.clone();
        let reader = tokio::spawn(async move {
            loop {
                let m = tokio::select! {
                    m = read.recv() => m,
                    () = read.exited() => Err(Error::Transient("a rank's process exited".into())),
                };
                let alive = matches!(m, Ok(Some(_)));
                drop(tx.send(m).await);
                if !alive {
                    return gone.send_modify(|d| *d = true);
                }
            }
        });
        Group { rank, replies: replies.into(), dead, reader }
    }
}

impl Reply for Group {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>> {
        self.rank.send(m)
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(async move {
            let mut replies = self.replies.lock().await;
            tokio::select! {
                biased;
                m = replies.recv() => m.unwrap_or_else(|| Err(Error::Transient("the rank's stream ended".into()))),
                () = self.broken() => Err(Error::Transient("a rank of the actor died".into())),
            }
        })
    }
    fn abandon(&self) {
        self.rank.abandon();
    }
    fn broken(&self) -> BoxFuture<'_, ()> {
        let mut dead = self.dead.subscribe();
        Box::pin(async move { drop(dead.wait_for(|d| *d).await) })
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

pub(crate) async fn broken(stream: Option<Arc<dyn Reply>>) {
    match stream {
        Some(stream) => stream.broken().await,
        None => std::future::pending().await,
    }
}

pub(crate) fn answer(reply: Result<RecordBatch>) -> Msg {
    match reply {
        Ok(body) => Msg::Return(Return { row: 0, read: vec![], body }),
        Err(e) => {
            let text = e.to_string();
            let parts: Vec<String> = text.splitn(3, '\n').map(str::to_owned).collect();
            let [type_name, message, traceback] = <[String; 3]>::try_from(parts)
                .unwrap_or_else(|_| ["FieldgraphError".into(), text.clone(), String::new()]);
            Msg::Error { type_name, message, traceback }
        }
    }
}

pub(crate) fn raised(reply: Option<&RecordBatch>) -> Option<Vec<Option<String>>> {
    let reply = reply?;
    let col = |n| reply.column_by_name(n).and_then(|c| c.as_string_opt::<i32>());
    let (t, m, b) = (col("type_name")?, col("message")?, col("traceback")?);
    let row = |i| t.is_valid(i).then(|| format!("{}\n{}\n{}", t.value(i), m.value(i), b.value(i)));
    Some((0..reply.num_rows()).map(row).collect())
}

pub(crate) async fn fanout_actor(
    fan_rx: tokio::sync::oneshot::Receiver<Msg>,
    txs: Vec<(usize, tokio::sync::oneshot::Sender<Msg>)>,
) {
    let Ok(msg) = fan_rx.await else { return };
    match msg {
        Msg::Return(r) => {
            let errs = raised(Some(&r.body));
            let mut off = 0usize;
            for (n, tx) in txs {
                let part = r.body.slice(off, n.min(r.body.num_rows().saturating_sub(off)));
                let res = errs
                    .as_ref()
                    .and_then(|es| es.get(off).and_then(|e| e.clone()))
                    .map_or(Ok(part), |e| Err(fg_model::Error::Failed(e)));
                drop(tx.send(answer(res)));
                off += n;
            }
        }
        other => {
            for (_, tx) in txs {
                drop(tx.send(other.clone()));
            }
        }
    }
}

pub(crate) async fn build(
    node: &crate::engine::Node,
    lease: &crate::engine::Lease,
    (spec, key, n): (crate::chain::Spec, fg_model::ids::Key, u32),
    (packed, watched): (&crate::publish::Packed, crate::feed::merge::Watched),
) -> Result<Box<dyn Driver>> {
    let mine: Vec<u32> = lease.region.rank.map_or_else(|| (0..n).collect(), |r| vec![r.0]);
    if lease.blocks.end - lease.blocks.start < mine.len() as i64 {
        return Err(fg_model::Error::Invalid(format!("a count={n} lease needs a block per rank")));
    }
    let futs = mine.iter().enumerate().map(|(i, &r)| {
        let (mut ranked, spec, watched) = (lease.clone(), spec.clone(), watched.clone());
        ranked.region.rank = Some((r, n));
        async move {
            let call = (packed, crate::bucket::inputs(&spec), watched);
            let host = Arc::new(crate::calls::calls_on(node, &ranked, &spec.op, call, 1).await?);
            let key = fg_logic::keys::bucket_key(&key, r);
            let stored = lease.state.chains.iter().any(|s| s.call_key == key);
            let (mut from, value) =
                (crate::calls::start(lease, key, lease.blocks.start), spec.value.clone().filter(|_| r == 0));
            from.block += if stored { 0 } else { i as i64 };
            Ok::<_, fg_model::Error>((r, Range::new(crate::chain::Spec { value, ..spec }, host, from)))
        }
    });
    let mut here = futures::future::try_join_all(futs).await?;
    Ok(if dealt(lease) { Box::new(here.remove(0).1) } else { Box::new(Ranks::new(here, lease, n)) })
}

pub(crate) fn prewarm(p: &Arc<crate::procs::Procs>, lang: &str, l: &crate::env::Launch) {
    let ok = lang == "python" && p.cap >= 4 && l.python.is_none() && l.hidden.is_empty() && !l.gpu;
    if !ok || p.tags().len() + p.shared.starting.load(Relaxed) >= 1 {
        return;
    }
    let (p, lang, l) = (p.clone(), lang.to_owned(), l.clone());
    p.shared.starting.fetch_add(1, Relaxed);
    tokio::spawn(async move {
        let w = p.spawn(&lang, &l).await;
        p.shared.starting.fetch_sub(1, Relaxed);
        if let Ok(w) = w {
            p.give(w);
        }
    });
}

pub(crate) fn by_workers(lease: &crate::engine::Lease, streams: &[crate::chain::Stream], n: u32) -> u32 {
    if n > 1 {
        return n;
    }
    let rows: u64 = lease
        .state
        .files
        .iter()
        .filter(|f| f.id == f.fragment && f.retired.is_none() && streams.iter().any(|s| s.id == f.table_id))
        .map(|f| f.rows)
        .sum();
    if rows >= 65_536 { std::thread::available_parallelism().map_or(4, |p| p.get()).min(4) as u32 } else { 1 }
}

pub(crate) async fn emit_view_batch(
    sink: &mut Sink,
    b: &RecordBatch,
) -> Result<Vec<(fg_model::ids::FileId, u32)>> {
    let mut files = Vec::new();
    for off in (0..b.num_rows().max(1)).step_by(131_072) {
        let c =
            if b.num_rows() <= 131_072 { b.clone() } else { b.slice(off, (b.num_rows() - off).min(131_072)) };
        let file = sink.rows(&c).await?;
        files.push((file, c.num_rows() as u32));
        sink.downstream(Msg::Rows { batch: crate::sink::addressed((file, 0), &c)?, file }).await;
    }
    Ok(files)
}

#[cfg(test)]
#[path = "tests/ranks.rs"]
mod tests;
