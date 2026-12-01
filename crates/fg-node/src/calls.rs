//! The chain and actor drivers of a lease: a `Range` per source or stream call, `Buckets` per
//! `by=` call, a `Rank` per `count=N` rank, and the actor an actor lease hosts.

use crate::actor::{Actor, Asks};
use crate::bucket::{self, Buckets};
use crate::cell::Cell;
use crate::chain::{Spec as ChainSpec, Start, Stream as ChainStream};
use crate::drivers::slots;
use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::publish::Packed;
use crate::range::Range;
use arrow_array::{RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::Schema;
use fg_logic::ir::{LeaseIr, Name, Node as IrNode, Param};
use fg_logic::keys;
use fg_model::ids::{Key, TableId};
use fg_model::record::ChainKind;
use fg_model::rpc::WorkerDef;
use fg_model::wire::Msg;
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::path::Path;
use std::sync::Arc;

/// The actor an actor lease hosts, and the calls routed to it (`actor/<name>/<seq>/<ticket>`,
/// the ticket being the lease's `region.session`). Its chain is keyed by its init call
/// (`cell_key(op_key, constants, [])`) and starts where the lease's stored chain says. Only a
/// `resume=` op checkpoints, so a restart resumes exactly when a checkpoint exists.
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
        let host = Arc::new(calls_on(node, lease, op, (packed, vec![]), 1).await?);
        let actor = Actor::new(op.clone(), init, true, host, start(lease, call_key));
        let ticket = lease.region.session.clone().unwrap_or_default();
        return Ok(Some((actor, node.host.actors.open(named, lease.generation, &ticket))));
    }
    Ok(None)
}

/// Rank `r` of a `count=N` group, the lease's region: input row j in table order goes to rank
/// `j mod N`, so this rank's chain reads rows `j ≡ r`. The ranks' group links are not closed here:
/// each rank runs in a lease of its own.
struct Rank {
    range: Range,
    r: u32,
    n: u32,
    /// Input rows seen: the next row's j.
    next: u64,
}

impl Driver for Rank {
    fn inputs(&self) -> Vec<InputSpec> {
        Driver::inputs(&self.range)
    }
    fn event<'a>(&'a mut self, mut ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        if let Msg::Rows { batch, .. } = &mut ev.msg {
            let (j, n, r) = (self.next, self.n as u64, self.r as u64);
            let mine: Vec<u32> =
                (0..batch.num_rows() as u64).filter(|i| (j + i) % n == r).map(|i| i as u32).collect();
            self.next += batch.num_rows() as u64;
            match take_record_batch(batch, &UInt32Array::from(mine)) {
                Ok(b) => *batch = b,
                Err(e) => return Box::pin(std::future::ready(Err(e.into()))),
            }
        }
        Driver::event(&mut self.range, ev, sink)
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Driver::round(&mut self.range, sink)
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Driver::finish(&mut self.range, sink)
    }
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
        let v = lease.lance.iter().find(|l| l.0 == lease.table).map(|l| (lease.table, l.1));
        let (reuse, in_flight) =
            (crate::reuse::Reuse::of(lease, &spec), workers * spec.op.exec.concurrency.max(1) as usize);
        drivers.push(Box::new(crate::expand::Expand::new(spec, (slots, in_flight), v, reuse)));
    }
    drivers.extend(chains(node, lease, ir, packed).await?);
    drivers.extend(crate::drivers::view(node, lease, ir, dir).await?);
    drivers.extend(crate::drivers::writers(lease, ir)?);
    let mut columns = vec![];
    for mut stage in crate::stages::stages(lease, ir)? {
        let assigned = lease.env.workers.iter().any(|w| w.ops.iter().any(|o| o.op == stage.op.name));
        if let (false, Some(profile)) = (assigned, &stage.op.exec.profile) {
            let (limits, left) = (&node.host.limits, node.host.budget); // `profile=` sizes its pool
            stage.slots = crate::budget::size(profile.parse()?, limits, left)?.processes as usize;
        }
        let slots = crate::drivers::slots(node, lease, &stage.op, stage.slots).await?;
        let key = stage.op.op_key;
        let mut column = crate::cell::Column::new(stage, node.store.clone(), slots);
        column.sliced = lease.options.slice.iter().filter(|s| s.0 == key).flat_map(|s| s.1.clone()).collect();
        column.only = lease.options.only.contains(&key);
        columns.push(column);
    }
    if !columns.is_empty() {
        drivers.push(Box::new(Cell::new(lease.table, columns, Some(node.procs.clone()))));
    }
    match drivers.is_empty() {
        true => Err(Error::Invalid("the lease runs no op this node drives".into())),
        false => Ok(drivers),
    }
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
        // Each bucket of a `by=` call holds an open call on its process for its whole life.
        let (processes, open) = match split {
            Split::By(_, n) => (n, bucket::P.div_ceil(n)),
            _ => (1, 1),
        };
        let value = spec.value.is_some();
        let mut hosts: Vec<Arc<dyn bucket::Host>> = vec![];
        for _ in 0..processes {
            let inputs = bucket::inputs(&spec);
            hosts.push(Arc::new(calls_on(node, lease, &spec.op, (packed, inputs), open).await?));
        }
        let host = hosts[0].clone();
        let range = |spec| Range::new(spec, host.clone(), start(lease, call_key));
        let starts = || lease.state.chains.iter().cloned().map(Into::into).collect();
        let driver: Box<dyn Driver> = match split {
            Split::One => Box::new(range(spec)),
            Split::By(by, _) => {
                Box::new(Buckets::new(spec, hosts, call_key, &by, lease.blocks.start, starts()))
            }
            Split::Rank(r, n) => Box::new(Rank { range: range(spec), r, n, next: 0 }),
        };
        drivers.push(match (writes, value) {
            (None, false) => driver,
            (table, _) => Box::new(Writing(table, driver)),
        });
    }
    Ok(drivers)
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
    /// Rank r of a `count=N` group (r, N).
    Rank(u32, u32),
}

/// A chain call: its spec, call key and split, and the table a row-producing call writes.
pub(crate) type ChainCall = (ChainSpec, Key, Split, Option<TableId>);

/// The chain calls of a lease.
pub(crate) fn calls(lease: &Lease, ir: &LeaseIr) -> Result<Vec<ChainCall>> {
    let mut calls = vec![];
    for name in &ir.run {
        let (op, params, constants, by, value) = match (name, ir.graph.nodes.get(name)) {
            (Name::Value(v), Some(IrNode::Value { op, params, constants })) => {
                (op, params, constants, None, Some(v))
            }
            (_, Some(IrNode::Rows { op, params, constants, over: None, by, .. })) => {
                (op, params, constants, by.as_ref(), None)
            }
            _ => continue,
        };
        let head = |t: &str| lease.heads.iter().find(|h| h.0 == t);
        let writes = name.table().filter(|_| value.is_none()).and_then(head).map(|h| h.1);
        let (mut streams, mut others, mut keys) = (vec![], vec![], vec![]);
        for (param, p) in params {
            let Param::Stream { table, column, .. } = p else {
                others.push((param.clone(), p.clone()));
                continue;
            };
            let h = head(table.as_str())
                .ok_or_else(|| Error::Invalid(format!("the lease has no head of {table}")))?;
            keys.push(keys::stream_key(h.1, column.as_deref()));
            let (param, table, columns) = (param.clone(), table.clone(), column.iter().cloned().collect());
            streams.push(ChainStream { param, table, id: h.1, columns });
        }
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let args = crate::stamp::args(
            &others,
            &RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one)?,
            &[0],
        )?;
        let mut call_key = keys::cell_key(&op.op_key, &constants.0, &keys);
        let lists = |w: &&WorkerDef| w.ops.iter().any(|l| l.op == op.name);
        let n = lease.env.workers.iter().filter(lists).map(|w| w.count).max().unwrap_or(1);
        let mut split = by.cloned().map_or(Split::One, |by| Split::By(by, n.max(1)));
        if n > 1 && split == Split::One && !streams.is_empty() && value.is_none() {
            let (r, of) =
                lease.region.rank.ok_or_else(|| Error::Invalid("a count=N lease has no rank".into()))?;
            (call_key, split) = (keys::bucket_key(&keys::group_key(&call_key, of), r), Split::Rank(r, of));
        }
        let read_version =
            streams.first().and_then(|s| head(s.table.as_str())).and_then(|h| h.2).unwrap_or(0);
        let kind = match (&split, streams.is_empty()) {
            (Split::Rank(..), _) => ChainKind::Group,
            (_, true) => ChainKind::Source,
            (_, false) => ChainKind::Stream,
        };
        let (op, value, retries) = (op.clone(), value.cloned(), op.exec.retries);
        let refresh = lease.options.refresh.contains(&op.op_key);
        let spec = ChainSpec { op, kind, streams, args, read_version, value, retries, refresh };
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
                let value =
                    values.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str()).ok_or_else(|| {
                        Error::Invalid(format!(
                            "secret {name:?} is not set, or does not open with this cluster's key"
                        ))
                    })?;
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
    Ok(crate::bucket::ipc(&batch)?.iter().map(|b| format!("{b:02x}")).collect())
}
