//! The chain and actor drivers of a lease: a `Range` per source or stream call, `Buckets` per
//! `by=` call, `Ranks` per `count=N` group (`ranks`), and the actor an actor lease hosts.

use crate::actor::{Actor, Asks};
use crate::bucket::{self, Buckets};
use crate::cell::Cell;
use crate::chain::{Spec as ChainSpec, Start, Stream as ChainStream};
use crate::drivers::slots;
use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::publish::Packed;
use crate::range::{Range, pass::Feeds};
use crate::ranks::Ranks;
use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::Schema;
use fg_logic::ir::{LeaseIr, Name, Node as IrNode, Param};
use fg_logic::keys;
use fg_model::ids::{Key, TableId};
use fg_model::record::ChainKind;
use fg_model::rpc::WorkerDef;
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::path::Path;
use std::sync::Arc;

/// The actor an actor lease hosts, and the calls routed to it (`actor/<name>/<seq>/<ticket>`, the
/// ticket being the lease's `region.session`). Its chain, keyed by its init call, starts at its last
/// checkpoint in the lease's own block: each session logs `[block, seq]` from seq 0.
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
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one)?;
        let init = crate::stamp::args(&params, &row, &[0])?;
        let call_key = keys::cell_key(&op.op_key, &constants.0, &[]);
        let mut host: Arc<dyn bucket::Host> = Arc::new(calls_on(node, lease, op, (packed, vec![]), 1).await?);
        if lease.region.rank.is_some() {
            host = Arc::new(crate::ranks::Once(host, Default::default()));
        }
        let start = Start { block: lease.blocks.start, ..start(lease, call_key) };
        let actor = Actor::new(op.clone(), init, true, host, start);
        let ticket = lease.region.session.clone().unwrap_or_default();
        let named = match lease.region.rank {
            Some((r, _)) if r > 0 => format!("{named}@{r}"), // rank r's streams: `actor/<name>@<r>/…`
            _ => named.clone(),
        };
        return Ok(Some((actor, node.host.actors.open(&named, lease.generation, &ticket))));
    }
    Ok(None)
}

/// The drivers of a lease: the 1→N driver, the chain drivers, a view's or writer's, and the Cell
/// driver for its 1→1 ops.
pub(crate) async fn build(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    (dir, packed): (&Path, &crate::publish::Packed),
) -> Result<Vec<Box<dyn Driver>>> {
    let mut drivers: Vec<Box<dyn Driver>> = vec![];
    if let Some(spec) = crate::stages::expansion(lease, ir)? {
        let worker = lease.env.workers.iter().find(|w| w.ops.iter().any(|l| l.op == spec.op.name));
        let workers = worker.map_or(1, |w| w.count.max(1) as usize);
        let slots = crate::drivers::slots(node, lease, &spec.op, workers).await?;
        let slots = slots.fed(feeds(node, lease, &spec.params)?);
        let v = lease.lance.iter().find(|l| l.0 == lease.table).map(|l| (lease.table, l.1));
        let in_flight = workers * spec.op.exec.concurrency.max(1) as usize;
        let reuse = crate::reuse::Reuse::of(lease, &spec).diffed(&node.store, lease, &spec).await?;
        drivers.push(Box::new(crate::expand::Expand::new(spec, (slots, in_flight), v, reuse)));
    }
    drivers.extend(chains(node, lease, ir, packed).await?);
    drivers.extend(crate::drivers::view(node, lease, ir, dir).await?);
    for writer in crate::writer::writers(lease, ir)? {
        drivers.push(writer.start(node, lease, ir).await?);
    }
    let mut columns = vec![];
    for mut stage in crate::stages::stages(lease, ir)? {
        let assigned = lease.env.workers.iter().any(|w| w.ops.iter().any(|o| o.op == stage.op.name));
        if !assigned {
            // An implicit worker: `profile=`, or the default placement `cpu`, sizes its pool.
            let profile = stage.op.exec.profile.as_deref().unwrap_or("cpu").parse()?;
            stage.slots =
                crate::budget::size(profile, &node.host.limits, node.host.budget)?.processes as usize;
        }
        let slots = crate::drivers::slots(node, lease, &stage.op, stage.slots).await?;
        // `concurrency` runs per process; one more call per unit waits there (`QUEUED`, K2).
        let slots = slots.depth(stage.op.exec.concurrency.max(1) * crate::column::QUEUED as u32);
        let (slots, key) = (slots.fed(feeds(node, lease, &stage.params)?), stage.op.op_key);
        let mut column = crate::cell::Column::new(stage, node.store.clone(), slots);
        column.sliced = lease.options.slice.iter().filter(|s| s.0 == key).flat_map(|s| s.1.clone()).collect();
        column.only = lease.options.only.contains(&key);
        columns.push(column);
    }
    if !columns.is_empty() {
        let rows = lease.state.id_runs.iter().filter(|r| r.table == lease.table).map(|r| (r.file, r.rows));
        drivers.push(Box::new(Cell::new(lease.table, columns, &rows.collect())));
    }
    let none = || Error::Invalid("the lease runs no op this node drives".into());
    (!drivers.is_empty()).then_some(drivers).ok_or_else(none)
}

/// The chain drivers of a lease: a `Range` per source or stream call (a value op, or a
/// row-producing op with no row input) and `Buckets` per `by=` call. Each starts fresh at link 0:
/// the lease carries no stored link decisions yet.
pub(crate) async fn chains(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    packed: &Packed,
) -> Result<Vec<Box<dyn Driver>>> {
    let mut drivers: Vec<Box<dyn Driver>> = vec![];
    for (spec, call_key, split, writes) in calls(lease, ir)? {
        // Each bucket of a `by=` call holds an open call on its process for its whole life; each
        // rank has a process of its own (`ranks`).
        let (processes, open) = match split {
            Split::By(_, n) => (n, bucket::P.div_ceil(n)),
            Split::Ranks(_) => (0, 1),
            Split::One => (1, 1),
        };
        let value = spec.value.is_some();
        let mut hosts: Vec<Arc<dyn bucket::Host>> = vec![];
        for _ in 0..processes {
            let inputs = bucket::inputs(&spec);
            hosts.push(Arc::new(calls_on(node, lease, &spec.op, (packed, inputs), open).await?));
        }
        let starts = || lease.state.chains.iter().cloned().map(Into::into).collect();
        let driver: Box<dyn Driver> = match split {
            Split::One => Box::new(Range::new(spec, hosts[0].clone(), start(lease, call_key))),
            Split::By(by, _) => {
                Box::new(Buckets::new(spec, hosts, call_key, &by, lease.blocks.start, starts()))
            }
            Split::Ranks(n) => ranks(node, lease, spec, call_key, n, packed).await?,
        };
        drivers.push(match (writes, value) {
            (None, false) => driver,
            (table, _) => Box::new(Writing(table, driver)),
        });
    }
    Ok(drivers)
}

/// The ranks of a rows op's group this lease runs: all N (one lease), else its region's rank. Rank
/// r's chain (call key `bucket_key(call_key, r)`, the lease's r-th block when fresh) runs on a
/// process of its own with rank r's environment. Rank 0 deals; a rank above it reads dealt rows.
async fn ranks(
    node: &Node,
    lease: &Lease,
    spec: ChainSpec,
    key: Key,
    n: u32,
    packed: &Packed,
) -> Result<Box<dyn Driver>> {
    let mine: Vec<u32> = lease.region.rank.map_or_else(|| (0..n).collect(), |r| vec![r.0]);
    if lease.blocks.end - lease.blocks.start < mine.len() as i64 {
        return Err(Error::Invalid(format!("a count={n} lease needs a block per rank")));
    }
    let mut here = vec![];
    for (i, &r) in mine.iter().enumerate() {
        let mut ranked = lease.clone();
        ranked.region.rank = Some((r, n));
        let inputs = bucket::inputs(&spec);
        let host = Arc::new(calls_on(node, &ranked, &spec.op, (packed, inputs), 1).await?);
        let key = keys::bucket_key(&key, r);
        let stored = lease.state.chains.iter().any(|s| s.call_key == key);
        let (mut from, value) = (start(lease, key), spec.value.clone().filter(|_| r == 0));
        from.block += if stored { 0 } else { i as i64 };
        here.push((r, Range::new(ChainSpec { value, ..spec.clone() }, host, from)));
    }
    Ok(match crate::ranks::dealt(lease) {
        true => Box::new(here.remove(0).1),
        false => Box::new(Ranks::new(here, lease, n)),
    })
}

/// The table each driver writes rows to (`table`: the lease's); none for a value's call.
pub(crate) fn outs(drivers: &[Box<dyn Driver>], table: TableId) -> Vec<Option<TableId>> {
    drivers.iter().map(|d| d.emits().then(|| d.writes().unwrap_or(table))).collect()
}

/// A chain driver writing table `.0` (a lease may write several: a loop component's members), or
/// no rows (a value's call).
struct Writing(Option<TableId>, Box<dyn Driver>);

impl Driver for Writing {
    fn inputs(&self) -> Vec<InputSpec> {
        self.1.inputs()
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.1.event(ev, sink)
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.1.round(sink)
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
    fn idle(&self) -> bool {
        self.1.idle()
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

/// Stream parameter `p` as the lease reads it, at its head: `None` for another parameter.
fn stream(lease: &Lease, param: &str, p: &Param) -> Option<Result<ChainStream>> {
    let Param::Stream { table, column, .. } = p else { return None };
    let h = lease.heads.iter().find(|h| h.0 == *table);
    let h = h.ok_or_else(|| Error::Invalid(format!("the lease has no head of {table}")));
    let (param, table, columns) = (param.to_owned(), table.clone(), column.iter().cloned().collect());
    Some(h.map(|h| ChainStream { param, table, id: h.1, columns }))
}

/// The feeds of the streams `params` take, for a per-row or 1→N stage's slots.
fn feeds(node: &Node, lease: &Lease, params: &[(String, Param)]) -> Result<Option<Arc<Feeds>>> {
    let streams: Vec<ChainStream> =
        params.iter().filter_map(|(n, p)| stream(lease, n, p)).collect::<Result<_>>()?;
    let (store, lease) = (node.store.clone(), Arc::new(lease.clone()));
    // Each stream's first read starts with the lease's own, not after the first call opens it.
    for s in &streams {
        let spec = InputSpec { table: s.id, ordered: true, columns: s.columns.clone() };
        let mut first = crate::feed::Rescan::new(store.clone(), lease.clone(), &spec, false).pass();
        tokio::spawn(async move { futures::StreamExt::next(&mut first).await });
    }
    Ok((!streams.is_empty()).then(|| Arc::new(Feeds { streams, store, lease })))
}

/// The host of a chain driver of `op` in `lease`.
/// `inputs`: its streams as the feed reads them, for second passes. `open` calls stay open at
/// once (a `by=` call's buckets), so the process takes at least that many.
async fn calls_on(
    node: &Node,
    lease: &Lease,
    op: &fg_logic::ir::OpSpec,
    (packed, inputs): (&Packed, Vec<InputSpec>),
    open: u32,
) -> Result<crate::upload::Calls> {
    let (store, lease, packed) = (node.store.clone(), Arc::new(lease.clone()), packed.clone());
    let slots = slots(node, &lease, op, 1).await?;
    let slots = if open > 1 { slots.depth(open.max(op.exec.concurrency.max(1) * 4)) } else { slots };
    Ok(crate::upload::Calls { slots, store, lease, packed, inputs })
}

/// The processes of op `name`: its worker's `count` (a multi-rank actor's ranks, a `by=` call's
/// bucket processes).
fn count(lease: &Lease, name: &str) -> u32 {
    let lists = |w: &&WorkerDef| w.ops.iter().any(|l| l.op == name);
    lease.env.workers.iter().filter(lists).map(|w| w.count).max().unwrap_or(1).max(1)
}

/// Where call `call_key` starts: its stored start in the lease, else fresh at link 0 of the lease's block.
pub(crate) fn start(lease: &Lease, call_key: Key) -> Start {
    let stored = lease.state.chains.iter().find(|s| s.call_key == call_key).cloned().map(Into::into);
    stored.unwrap_or(Start { call_key, block: lease.blocks.start, ..Default::default() })
}

/// How a chain call splits its input.
#[derive(Debug, PartialEq)]
pub(crate) enum Split {
    One,
    /// `by=` buckets on the column, bucket b on process b mod the worker's count.
    By(String, u32),
    /// The N ranks of a `count=N` group, one lease (`ranks::Ranks`).
    Ranks(u32),
}

/// A chain call: its spec, call key and split, and the table a row-producing call writes.
pub(crate) type ChainCall = (ChainSpec, Key, Split, Option<TableId>);

/// The chain calls of a lease.
pub(crate) fn calls(lease: &Lease, ir: &LeaseIr) -> Result<Vec<ChainCall>> {
    let mut calls = vec![];
    // A lease writing several tables runs a loop component: its stream members restart together.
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
        // A loop member's rows go to its own table: an unnamed output's is its writer's.
        let table = fg_logic::loops::output_table(&ir.graph, name).filter(|_| value.is_none());
        let writes = table.and_then(head).map(|h| h.1);
        let (mut streams, mut others, mut keys) = (vec![], vec![], vec![]);
        for (param, p) in params {
            let Some(s) = stream(lease, param, p).transpose()? else {
                others.push((param.clone(), p.clone()));
                continue;
            };
            if tables.len() < 2 || !tables.contains(s.table.as_str()) {
                keys.push(keys::stream_key(s.id, s.columns.first().map(String::as_str))); // a loop's: its outside inputs
            }
            streams.push(s);
        }
        let member = |t: &str| Key::derive(fg_model::ids::Domain::Cell, &[b"loop member", t.as_bytes()]);
        keys.extend(table.filter(|_| tables.len() > 1).map(member)); // which member, by table name
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let empty = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one)?;
        let args = crate::stamp::args(&others, &empty, &[0])?;
        let (call_key, n) = (keys::cell_key(&op.op_key, &constants.0, &keys), count(lease, &op.name));
        let ranks = n > 1 && by.is_none() && !streams.is_empty() && value.is_none();
        // A kept key's stored chains (its ranks' or buckets') continue under its own call key (`keep=`).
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
        let read_version =
            streams.first().and_then(|s| head(s.table.as_str())).and_then(|h| h.2).unwrap_or(0);
        let kind = match (&split, streams.is_empty()) {
            (Split::Ranks(_), _) => ChainKind::Group,
            (_, false) if tables.len() > 1 => ChainKind::Loop,
            (_, true) => ChainKind::Source,
            (_, false) => ChainKind::Stream,
        };
        // A source, stream or group call's return (rank 0's) is its table's `.result`, under its Rows name.
        let single = matches!(name, Name::Rows(_)) && !matches!(split, Split::By(..)) && writes.is_some();
        let rows = name.table().filter(|_| single).map(String::from);
        let (op, value, retries) = (op.clone(), value.cloned().or(rows), op.exec.retries);
        let refresh = lease.options.refresh.contains(&op.op_key);
        let spec = ChainSpec { op, kind, streams, args, read_version, value, key, retries, refresh };
        calls.push((spec, call_key, split, writes));
    }
    Ok(calls)
}

/// Turns each `fg.secret(name)` argument (and init argument) into a constant of its value from the
/// lease. The value's field is marked `fg.secret`, so call records name the secret, not its value;
/// a constant never enters a key.
pub(crate) fn open_secrets(graph: &mut fg_logic::ir::GraphSpec, values: &[(String, String)]) -> Result<()> {
    fn open(p: &mut Param, values: &[(String, String)]) -> Result<()> {
        match p {
            Param::Secret(name) => {
                let unset =
                    || format!("secret {name:?} is not set, or does not open with this cluster's key");
                let value = values.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str());
                let value = value.ok_or_else(|| Error::Invalid(unset()))?;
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

/// A secret's one-row utf8 column, as a constant's IPC in hex (K11), its field marked `fg.secret`.
fn secret_constant(name: &str, value: &str) -> Result<String> {
    let meta = [(crate::records::SECRET.to_owned(), name.to_owned())].into();
    let field = arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, true).with_metadata(meta);
    let column: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec![value]));
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column])?;
    Ok(crate::records::ipc(&batch)?.iter().map(|b| format!("{b:02x}")).collect())
}
