//! Lease driver builders (`actor`, `build`, `chains`, `calls`, `open_secrets`).

use crate::actor::{Actor, Asks};
use crate::bucket::{self, Buckets};
use crate::chain::{Spec as ChainSpec, Start, Stream as ChainStream};
use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::range::{Range, pass::Feeds};
use crate::{cell::Cell, drivers::slots, feed::merge::Watched, publish::Packed, ranks::Ranks};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_logic::{ir::LeaseIr, ir::Name, ir::Node as IrNode, ir::Param, keys};
use fg_model::{Error, Result, ids::Key, ids::TableId, record::ChainKind, rpc::WorkerDef};
use futures::future::BoxFuture;
use std::{path::Path, sync::Arc};

pub(crate) async fn actor(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    packed: &Packed,
) -> Result<Option<(Actor, Asks)>> {
    for name in &ir.run {
        let (Name::Actor(named), Some(IrNode::Actor { op, params, constants })) =
            (name, ir.graph.nodes.get(name))
        else {
            continue;
        };
        let params: Vec<(String, Param)> = params.clone().into_iter().collect();
        let init = crate::stamp::args(&params, &crate::stamp::one_row()?, &[0])?;
        let call_key = keys::cell_key(&op.op_key, &constants.0, &[]);
        let call = (packed, vec![], Default::default());
        let mut host: Arc<dyn bucket::Host> = Arc::new(calls_on(node, lease, op, call, 1).await?);
        if lease.region.rank.is_some() {
            host = Arc::new(crate::ranks::Once(host, Default::default()));
        }
        let start = Start { block: lease.blocks.start, ..start(lease, call_key, lease.blocks.start) };
        let actor = Actor::new(op.clone(), init, true, host, start);
        let ticket = lease.region.session.clone().unwrap_or_default();
        let rank = lease.region.rank.filter(|r| r.0 > 0);
        let named = rank.map_or_else(|| named.clone(), |r| format!("{named}@{}", r.0));
        return Ok(Some((actor, node.host.actors.open(&named, lease.generation, &ticket))));
    }
    Ok(None)
}

pub(crate) async fn build(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    (dir, packed, watched): (&Path, &Packed, Watched),
) -> Result<Vec<Box<dyn Driver>>> {
    let mut drivers: Vec<Box<dyn Driver>> = vec![];
    for mut spec in crate::stages::expansions(lease, ir)? {
        let unstored = crate::writer::unstored_for(node, lease, ir, spec.over, &spec.params).await?;
        spec.streams.extend(unstored.iter().map(|c| c.stage.recipe()));
        let reuse = crate::reuse::Reuse::of(lease, &spec)
            .live_cols(lease, &spec, &ir.graph)
            .diffed(&node.store, lease, &spec)
            .await?;
        let worker = lease.env.workers.iter().find(|w| w.ops.iter().any(|l| l.op == spec.op.name));
        let default_workers = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 4));
        let workers = worker.map_or(default_workers, |w| w.count.max(1) as usize);
        let warm = !reuse.short_circuits(lease, &spec);
        let slots = slots(node, lease, &spec.op, workers, warm).await?.fed(feeds(node, lease, &spec.params)?);
        let v = lease.lance.iter().find(|l| l.0 == lease.table).map(|l| (lease.table, l.1));
        let in_flight = workers * spec.op.exec.concurrency.max(1) as usize;
        let live = lease.options.follow
            || !lease.options.live.is_empty()
            || lease.inputs.iter().any(|i| !i.producers.is_empty());
        let ordered = !lease.followers.is_empty()
            || ir.run.iter().any(|n| !matches!(n, Name::Rows(_) | Name::Writer { .. }));
        let d =
            crate::expand::Expand::new(spec, (slots, in_flight), v, reuse).config(live, ordered, unstored);
        drivers.push(Box::new(d));
    }
    drivers.extend(chains(node, lease, ir, (packed, watched)).await?);
    drivers.extend(crate::drivers::view(node, lease, ir, dir).await?);
    for writer in crate::writer::writers(lease, ir)? {
        drivers.push(writer.start(node, lease, ir).await?);
    }
    let live_frags = crate::cutoff::live_fragments(&lease.state.files, lease.table);
    let mut columns = vec![];
    for (idx, mut stage) in crate::stages::stages(lease, ir)?.into_iter().enumerate() {
        if !lease.env.workers.iter().any(|w| w.ops.iter().any(|o| o.op == stage.op.name)) {
            let profile =
                crate::budget::default_profile(stage.op.exec.profile.as_deref(), node.host.limits.gpus)?;
            stage.slots =
                crate::budget::size(profile, &node.host.limits, node.host.budget)?.processes as usize;
        }
        let single = stage.op.exec.batch.is_none() && stage.op.exec.timeout_ms.is_some();
        let (queued, key) = (if single { 1 } else { crate::batcher::QUEUED as u32 }, stage.op.op_key);
        let sliced = lease.options.slice.iter().filter(|s| s.0 == key).flat_map(|s| s.1.clone()).collect();
        let warm = idx == 0 && crate::stages::needs_warm(lease, &stage, &live_frags, &sliced);
        let slots = slots(node, lease, &stage.op, stage.slots, warm)
            .await?
            .depth(stage.op.exec.concurrency.max(1) * queued)
            .fed(feeds(node, lease, &stage.params)?);
        let mut column = crate::cell::Column::new(stage, node.store.clone(), slots);
        (column.sliced, column.only) = (sliced, lease.options.only.contains(&key));
        columns.push(column);
    }
    if !columns.is_empty() {
        let rows = lease.state.id_runs.iter().filter(|r| r.table == lease.table).map(|r| (r.file, r.rows));
        let wide = |d: &dyn Driver| d.inputs().iter().any(|i| i.table == lease.table && i.columns.is_empty());
        let full = !lease.followers.is_empty() || drivers.iter().any(|d| wide(d.as_ref()));
        drivers.push(Box::new(Cell::new(lease.table, columns, &rows.collect()).full(full)));
    }
    if drivers.is_empty() {
        return Err(Error::Invalid("the lease runs no op this node drives".into()));
    }
    Ok(drivers)
}

pub(crate) async fn chains(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    (packed, watched): (&Packed, Watched),
) -> Result<Vec<Box<dyn Driver>>> {
    let mut drivers: Vec<Box<dyn Driver>> = vec![];
    for (spec, call_key, split, writes, block) in calls(lease, ir)? {
        let (processes, open) = match split {
            Split::By(_, n) => (n, bucket::P.div_ceil(n)),
            Split::Ranks(_) => (0, 1),
            Split::One => (1, 1),
        };
        let value = spec.value.is_some();
        let mut hosts: Vec<Arc<dyn bucket::Host>> = vec![];
        for _ in 0..processes {
            let call = (packed, bucket::inputs(&spec), watched.clone());
            hosts.push(Arc::new(calls_on(node, lease, &spec.op, call, open).await?));
        }
        let failed = crate::flight::failed_map(&node.store, lease, &spec.streams).await?;
        let starts = || lease.state.chains.iter().cloned().map(Into::into).collect();
        let driver: Box<dyn Driver> = match split {
            Split::One => Box::new(
                Range::new(spec, hosts[0].clone(), start(lease, call_key, block)).with_failed(failed),
            ),
            Split::By(by, _) => {
                let lazy = crate::lazy_bucket::LazyBucket::for_stream(&node.store, lease, &spec, &by);
                let b = Buckets::new(spec, hosts, call_key, &by, block, starts());
                Box::new(b.lazy(lazy).with_failed(failed))
            }
            Split::Ranks(n) => ranks(node, lease, (spec, call_key, n), (packed, watched.clone())).await?,
        };
        drivers.push(match (writes, value) {
            (None, false) => driver,
            (table, _) => Box::new(Writing(table, driver)),
        });
    }
    Ok(drivers)
}

async fn ranks(
    node: &Node,
    lease: &Lease,
    (spec, key, n): (ChainSpec, Key, u32),
    (packed, watched): (&Packed, Watched),
) -> Result<Box<dyn Driver>> {
    let mine: Vec<u32> = lease.region.rank.map_or_else(|| (0..n).collect(), |r| vec![r.0]);
    if lease.blocks.end - lease.blocks.start < mine.len() as i64 {
        return Err(Error::Invalid(format!("a count={n} lease needs a block per rank")));
    }
    let mut here = vec![];
    for (i, &r) in mine.iter().enumerate() {
        let mut ranked = lease.clone();
        ranked.region.rank = Some((r, n));
        let call = (packed, bucket::inputs(&spec), watched.clone());
        let host = Arc::new(calls_on(node, &ranked, &spec.op, call, 1).await?);
        let key = keys::bucket_key(&key, r);
        let stored = lease.state.chains.iter().any(|s| s.call_key == key);
        let (mut from, value) =
            (start(lease, key, lease.blocks.start), spec.value.clone().filter(|_| r == 0));
        from.block += if stored { 0 } else { i as i64 };
        here.push((r, Range::new(ChainSpec { value, ..spec.clone() }, host, from)));
    }
    Ok(if crate::ranks::dealt(lease) {
        Box::new(here.remove(0).1)
    } else {
        Box::new(Ranks::new(here, lease, n))
    })
}

pub(crate) fn outs(drivers: &[Box<dyn Driver>], table: TableId) -> Vec<Option<TableId>> {
    drivers.iter().map(|d| d.emits().then(|| d.writes().unwrap_or(table))).collect()
}

struct Writing(Option<TableId>, Box<dyn Driver>);

impl Driver for Writing {
    fn inputs(&self) -> Vec<InputSpec> {
        self.1.inputs()
    }
    fn skips(&self, table: TableId) -> std::collections::BTreeSet<fg_model::ids::FileId> {
        self.1.skips(table)
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.1.event(ev, sink)
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.1.round(sink)
    }
    fn wake<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.1.wake(sink)
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.1.finish(sink)
    }
    fn stealable(&self) -> bool {
        self.1.stealable()
    }
    fn done(&self) -> bool {
        self.1.done()
    }
    fn resumed(&self) -> bool {
        self.1.resumed()
    }
    fn idle(&self) -> bool {
        self.1.idle()
    }
    fn takes(&self) -> bool {
        self.1.takes()
    }
    fn takes_marks(&self) -> bool {
        self.1.takes_marks()
    }
    fn writes(&self) -> Option<TableId> {
        self.0
    }
    fn emits(&self) -> bool {
        self.0.is_some()
    }
    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        self.1.wake_on(wake)
    }
}

fn stream(lease: &Lease, param: &str, p: &Param) -> Option<Result<ChainStream>> {
    let Param::Stream { table, column, .. } = p else { return None };
    let h = lease.heads.iter().find(|h| h.0 == *table);
    let h = h.ok_or_else(|| Error::Invalid(format!("the lease has no head of {table}")));
    let (param, table, columns) = (param.to_owned(), table.clone(), column.iter().cloned().collect());
    Some(h.map(|h| ChainStream { param, table, id: h.1, columns }))
}

fn feeds(node: &Node, lease: &Lease, params: &[(String, Param)]) -> Result<Option<Arc<Feeds>>> {
    let streams: Vec<ChainStream> =
        params.iter().filter_map(|(n, p)| stream(lease, n, p)).collect::<Result<_>>()?;
    let (store, lease) = (node.store.clone(), Arc::new(lease.clone()));
    for s in &streams {
        let spec = InputSpec { table: s.id, ordered: true, columns: s.columns.clone() };
        let mut first = crate::feed::Rescan::new(store.clone(), lease.clone(), &spec, false).pass();
        tokio::spawn(async move { futures::StreamExt::next(&mut first).await });
    }
    Ok((!streams.is_empty()).then(|| Arc::new(Feeds { streams, store, lease })))
}

async fn calls_on(
    node: &Node,
    lease: &Lease,
    op: &fg_logic::ir::OpSpec,
    (packed, inputs, watched): (&Packed, Vec<InputSpec>, Watched),
    open: u32,
) -> Result<crate::upload::Calls> {
    let (store, lease, packed) = (node.store.clone(), Arc::new(lease.clone()), packed.clone());
    let slots = slots(node, &lease, op, 1, true).await?;
    let slots = if open > 1 { slots.depth(open.max(op.exec.concurrency.max(1) * 4)) } else { slots };
    Ok(crate::upload::Calls { slots, store, lease, packed, inputs, watched })
}

fn count(lease: &Lease, name: &str) -> u32 {
    let lists = |w: &&WorkerDef| w.ops.iter().any(|l| l.op == name);
    lease.env.workers.iter().filter(lists).map(|w| w.count).max().unwrap_or(1).max(1)
}

pub(crate) fn start(lease: &Lease, call_key: Key, block: i64) -> Start {
    let stored = lease.state.chains.iter().find(|s| s.call_key == call_key).cloned().map(Into::into);
    stored.unwrap_or(Start { call_key, block, ..Default::default() })
}

#[derive(Debug, PartialEq)]
pub(crate) enum Split {
    One,
    By(String, u32),
    Ranks(u32),
}

pub(crate) type ChainCall = (ChainSpec, Key, Split, Option<TableId>, i64);

pub(crate) fn calls(lease: &Lease, ir: &LeaseIr) -> Result<Vec<ChainCall>> {
    let mut calls = vec![];
    let tables: std::collections::BTreeSet<_> =
        ir.run.iter().filter_map(|n| fg_logic::loops::output_table(&ir.graph, n)).collect();
    for name in &ir.run {
        let (op, params, constants, by, value, key) = match (name, ir.graph.nodes.get(name)) {
            (Name::Value(v), Some(IrNode::Value { op, params, constants })) => {
                (op, params, constants, None, Some(v), String::new())
            }
            (_, Some(IrNode::Rows { op, params, constants, over: None, by, id_field })) => {
                (op, params, constants, by.as_ref(), None, id_field.clone())
            }
            _ => continue,
        };
        let head = |t: &str| lease.heads.iter().find(|h| h.0 == t);
        let table = fg_logic::loops::output_table(&ir.graph, name).filter(|_| value.is_none());
        let writes = table.and_then(head).map(|h| h.1);
        let ext = |t: &str| tables.len() < 2 || !tables.contains(t);
        let (mut streams, mut others, mut keys) = (vec![], vec![], vec![]);
        for (param, p) in params {
            let Some(s) = stream(lease, param, p).transpose()? else {
                others.push((param.clone(), p.clone()));
                continue;
            };
            if ext(s.table.as_str()) {
                keys.push(keys::stream_key(s.id, s.columns.first().map(String::as_str)));
            }
            streams.push(s);
        }
        let member = |t: &str| Key::derive(fg_model::ids::Domain::Cell, &[b"loop member", t.as_bytes()]);
        keys.extend(table.filter(|_| tables.len() > 1).map(member));
        let args = crate::stamp::args(&others, &crate::stamp::one_row()?, &[0])?;
        let (call_key, n) = (keys::cell_key(&op.op_key, &constants.0, &keys), count(lease, &op.name));
        let ranks = n > 1 && by.is_none() && !streams.is_empty() && value.is_none();
        let chains = |c: Key| match (ranks, by) {
            (true, _) => (0..n).map(|r| keys::bucket_key(&keys::group_key(&c, n), r)).collect(),
            (_, Some(_)) => (0..crate::bucket::P).map(|b| keys::bucket_key(&c, b)).collect(),
            _ => vec![c],
        };
        let stored = |c: &Key| chains(*c).iter().any(|k| lease.state.chains.iter().any(|s| s.call_key == *k));
        let kept = lease.state.keeps.iter().filter(|k| k.0 == op.op_key).flat_map(|k| &k.1);
        let kept = kept.map(|k| keys::cell_key(k, &constants.0, &keys)).find(stored);
        let mut call_key = kept.filter(|_| !stored(&call_key)).unwrap_or(call_key);
        let mut split = by.cloned().map_or(Split::One, |by| Split::By(by, n));
        if ranks {
            (call_key, split) = (keys::group_key(&call_key, n), Split::Ranks(n));
        }
        let first = streams.iter().find(|s| ext(&s.table)).or(streams.first());
        let read_version = first.and_then(|s| head(&s.table)).and_then(|h| h.2).unwrap_or(0);
        let kind = match (&split, streams.is_empty()) {
            (Split::Ranks(_), _) => ChainKind::Group,
            (_, false) if tables.len() > 1 => ChainKind::Loop,
            (_, true) => ChainKind::Source,
            (_, false) => ChainKind::Stream,
        };
        let single = matches!(name, Name::Rows(_)) && !matches!(split, Split::By(..)) && writes.is_some();
        let rows = name.table().filter(|_| single).map(String::from);
        let (op, value, retries) = (op.clone(), value.cloned().or(rows), op.exec.retries.saturating_sub(1));
        let refresh = lease.options.refresh.contains(&op.op_key);
        let node = |s: &str, t: &str| ir.graph.nodes.get(&Name::Writer { table: t.into(), source: s.into() });
        let rank = match (name, table) {
            (Name::Rows(s), Some(t)) => match node(s, t) {
                Some(IrNode::Writer { rank: Some(r), .. }) => *r,
                _ => lease.blocks.start,
            },
            _ => lease.blocks.start,
        };
        let block = rank.max(lease.blocks.start);
        let spec = ChainSpec { op, kind, streams, args, read_version, value, key, retries, refresh };
        calls.push((spec, call_key, split, writes, block));
    }
    Ok(calls)
}

pub(crate) fn open_secrets(graph: &mut fg_logic::ir::GraphSpec, values: &[(String, String)]) -> Result<()> {
    fn open(p: &mut Param, values: &[(String, String)]) -> Result<()> {
        match p {
            Param::Secret(name) => {
                let msg = format!("secret {name:?} is not set, or does not open with this cluster's key");
                let val = values.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str());
                let value = val.ok_or_else(|| Error::Invalid(msg))?;
                let hash = Key::derive(fg_model::ids::Domain::Cell, &[b"secret", name.as_bytes()]);
                *p = Param::Constant { hash, value: secret_constant(name, value)? };
            }
            Param::List(ps) => ps.iter_mut().try_for_each(|p| open(p, values))?,
            Param::Map(ps) => ps.values_mut().try_for_each(|p| open(p, values))?,
            _ => {}
        }
        Ok(())
    }
    for node in graph.nodes.values_mut() {
        if let IrNode::Column { op, params, .. }
        | IrNode::Value { op, params, .. }
        | IrNode::Rows { op, params, .. }
        | IrNode::Actor { op, params, .. } = node
        {
            params.values_mut().chain(op.init.values_mut()).try_for_each(|p| open(p, values))?;
        }
    }
    Ok(())
}

fn secret_constant(name: &str, value: &str) -> Result<String> {
    let (meta, col) = (
        [(crate::records::SECRET.to_owned(), name.to_owned())].into(),
        Arc::new(arrow_array::StringArray::from(vec![value])) as arrow_array::ArrayRef,
    );
    let field = arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, true).with_metadata(meta);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![col])?;
    Ok(crate::records::ipc(&batch)?.iter().map(|b| format!("{b:02x}")).collect())
}
