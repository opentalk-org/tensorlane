//! Co-located in-worker generator loop driver (`__fg_loop__`).
//!
//! When all members of a `ChainKind::Loop` lease are fresh, stateless Python generator ops with
//! internal-only streams on the same worker environment, this driver runs them cooperatively inside
//! one worker process (zero per-row Arrow IPC / Unix socket hops) while preserving each member's
//! `Chain`, `LinkRecord`, `ChainRecord`, and Lance fragment output.

use crate::bucket::{self, Sink as ChainSink};
use crate::calls::{ChainCall, Split, calls_on, start};
use crate::chain::{Chain, Spec as ChainSpec};
use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::feed::merge::Watched;
use crate::publish::Packed;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use fg_model::formats::Loc;
use fg_model::ids::TableId;
use fg_model::lease::Base64;
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::wire::{Call, Mark, Msg};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::collections::BTreeSet;
use std::sync::Arc;

struct Member {
    spec: ChainSpec,
    table: TableId,
    chain: Chain,
}

pub(crate) struct LoopDriver {
    members: Vec<Member>,
    extra: Vec<TableId>,
    host: Arc<dyn bucket::Host>,
    done: bool,
}

pub(crate) async fn try_build(
    node: &Node,
    lease: &Lease,
    calls: &[ChainCall],
    (packed, watched): (&Packed, &Watched),
) -> Result<Option<Box<dyn Driver>>> {
    if calls.len() < 2
        || lease.options.follow
        || !lease.options.live.is_empty()
        || !lease.followers.is_empty()
    {
        return Ok(None);
    }
    let tables: BTreeSet<TableId> = calls.iter().filter_map(|c| c.3).collect();
    if tables.len() != calls.len() {
        return Ok(None);
    }
    let env0 = lease.env.workers.iter().find(|w| w.ops.iter().any(|l| l.op == calls[0].0.op.name));
    for (spec, call_key, split, writes, block) in calls {
        if spec.kind != ChainKind::Loop
            || !matches!(split, Split::One)
            || writes.is_none()
            || spec.op.lang != "python"
            || !spec.op.init.is_empty()
            || spec.op.exec.timeout_ms.is_some()
            || spec.op.entry.contains("resume=")
            || spec.streams.iter().any(|s| !tables.contains(&s.id))
        {
            return Ok(None);
        }
        let s = start(lease, *call_key, *block);
        if s.from > 0 || !s.links.is_empty() {
            return Ok(None);
        }
        let env = lease.env.workers.iter().find(|w| w.ops.iter().any(|l| l.op == spec.op.name));
        if env.map(|e| &e.name) != env0.map(|e| &e.name) {
            return Ok(None);
        }
    }
    let call = (packed, vec![], watched.clone());
    let host: Arc<dyn bucket::Host> = Arc::new(calls_on(node, lease, &calls[0].0.op, call, 1).await?);
    let mut members = Vec::with_capacity(calls.len());
    for (spec, call_key, _, writes, block) in calls {
        let s = start(lease, *call_key, *block);
        let chain = Chain::open(spec.op.op_key, spec.kind, spec.read_version, s);
        members.push(Member { spec: spec.clone(), table: writes.unwrap(), chain });
    }
    let extra = members.iter().skip(1).map(|m| m.table).collect();
    Ok(Some(Box::new(LoopDriver { members, extra, host, done: false })))
}

impl LoopDriver {
    fn spec_batch(&self) -> Result<RecordBatch> {
        let mut ms = Vec::with_capacity(self.members.len());
        for m in &self.members {
            let mut streams = Vec::with_capacity(m.spec.streams.len());
            for s in &m.spec.streams {
                let from = self
                    .members
                    .iter()
                    .position(|o| o.table == s.id)
                    .ok_or_else(|| Error::Invalid(format!("loop input {} not in loop", s.table)))?;
                streams.push(serde_json::json!({
                    "param": s.param,
                    "from": from,
                    "columns": s.columns,
                }));
            }
            let args = Base64(crate::chain::ipc(&m.spec.args)?);
            ms.push(serde_json::json!({
                "entry": m.spec.op.entry,
                "args": args,
                "seed": m.chain.seed(),
                "streams": streams,
            }));
        }
        let json = serde_json::json!({ "members": ms }).to_string();
        Ok(RecordBatch::try_from_iter([("spec", Arc::new(StringArray::from(vec![json])) as ArrayRef)])?)
    }

    async fn run(&mut self, sink: &mut Sink) -> Result<()> {
        if self.done {
            return Ok(());
        }
        let args = self.spec_batch()?;
        let now = crate::records::micros();
        for m in &mut self.members {
            m.chain.started = Some(now);
        }
        let m0 = &self.members[0];
        let call = Call {
            op_key: m0.spec.op.op_key,
            call_key: m0.chain.call_key,
            seed: m0.chain.seed(),
            lang: m0.spec.op.lang.clone(),
            entry: "__fg_loop__".into(),
            args,
            instance: None,
            method: None,
            streams: vec![],
            tmpdir: String::new(),
            batch: false,
            bundle: None,
        };
        let reply = self.host.call(call).await?;
        loop {
            match reply.recv().await? {
                Some(Msg::Yield(y)) => {
                    let idx = y.read.first().copied().unwrap_or(0) as usize;
                    let m = self
                        .members
                        .get_mut(idx)
                        .ok_or_else(|| Error::Corrupt(format!("loop member {idx} out of range")))?;
                    sink.target(Some(m.table));
                    let cursor = m.spec.streams.first().map(|s| (s.table.as_str(), 1u32));
                    for body in crate::stamp::split(crate::stamp::typed(y.body)?) {
                        let placed = m.chain.place(body, cursor, &m.spec.key)?;
                        let n = placed.num_rows() as u32;
                        let (file, row) = sink.yields(&placed).await?;
                        m.chain.wrote(Loc { file, row, n });
                    }
                }
                Some(Msg::Return(_)) | None => break,
                Some(Msg::Error { type_name, message, traceback }) => {
                    return Err(Error::Failed(format!("{type_name}\n{message}\n{traceback}")));
                }
                Some(_) => {}
            }
        }
        for m in &mut self.members {
            sink.target(Some(m.table));
            let closed = m.chain.close(None);
            sink.link(closed.link);
            sink.chain(m.chain.record(ChainStatus::Open));
            let stale = m.chain.finish();
            for l in stale {
                sink.void_own(l.file, (l.row..l.row + l.n).collect());
            }
            for out in m.chain.ended(&m.spec.op, 0, ChainStatus::Returned)? {
                ChainSink::put(sink, out);
            }
            sink.emit_voids().await?;
            sink.downstream(Msg::Mark(Mark::End)).await;
        }
        drop(reply);
        self.host.give_back().await;
        self.done = true;
        Ok(())
    }
}

impl Driver for LoopDriver {
    fn inputs(&self) -> Vec<InputSpec> {
        vec![]
    }
    fn event<'a>(&'a mut self, _: Event, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.run(sink))
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.run(sink))
    }
    fn stealable(&self) -> bool {
        false
    }
    fn done(&self) -> bool {
        self.done
    }
    fn writes(&self) -> Option<TableId> {
        self.members.first().map(|m| m.table)
    }
    fn extra_writes(&self) -> &[TableId] {
        &self.extra
    }
}

pub(crate) async fn answer(
    mut control: tokio::sync::mpsc::Receiver<Msg>,
    generation: fg_model::ids::GenId,
    queue: crate::feed::Queue,
    replies: Option<tokio::sync::mpsc::Sender<Msg>>,
    (followers, notices): (
        std::collections::BTreeMap<TableId, tokio::sync::mpsc::Sender<Vec<fg_model::wire::Follower>>>,
        tokio::sync::mpsc::Sender<fg_model::wire::Notice>,
    ),
) {
    use fg_model::wire::{Region, Stolen};
    while let Some(msg) = control.recv().await {
        match (msg, &replies) {
            (Msg::Followers(f), _) if followers.contains_key(&f.table) => {
                drop(followers[&f.table].try_send(f.followers))
            }
            (Msg::Notice(n), _) => drop(notices.send(n).await),
            (Msg::Steal(s), Some(replies)) if s.generation == generation => {
                let fragments = Some(queue.steal(&s.take.fragments.unwrap_or_default()));
                let gave = Region { fragments, ..Default::default() };
                drop(replies.send(Msg::Stolen(Stolen { generation, gave, read_to: vec![] })).await);
            }
            _ => {}
        }
    }
}
