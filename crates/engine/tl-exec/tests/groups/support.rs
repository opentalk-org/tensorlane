//! A grouped operation over in-memory rows, and a worker that renders each
//! scope as text: its key, then the values of every argument in order.
use crate::job::Job;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::Schema;
use futures_util::{
    StreamExt,
    future::BoxFuture,
    stream::{self, BoxStream},
};
use std::{
    collections::VecDeque,
    pin::pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use tl_core::{Hash, Map, Result, runtime};
use tl_exec::{
    AssignedUnit, CheckedOutput, Destination, Emission, Invocation, Lag, Output, PortReceipt, Read, Streams,
    UnitRef, WorkerCall, execute, worker_fields,
};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputRef, InvocationScope, LineageId, OpKind, OpNode,
    OutputDelivery, PersistMode, Projection, Runtime, TypeSpec,
};
use tl_types::WorkKind;

pub type Row = (&'static str, i64);
pub type Source<'a> = &'a [Row];

pub fn keys(scope: InvocationScope) -> usize {
    match scope {
        InvocationScope::Keyed { keys } | InvocationScope::Window { keys, .. } => keys as usize,
        _ => 0,
    }
}

/// One argument per `(domain, delivery)`, all reading the values of its domain.
pub fn grouped(scope: InvocationScope, args: &[(usize, Delivery)], rows: u64) -> Job {
    let mut call = CallSpec {
        file: "ops.py".into(),
        symbol: "render".into(),
        scope,
        output: OutputDelivery::Single,
        ..Default::default()
    };
    let mut inputs = Map::new();
    for (i, &(domain, delivery)) in args.iter().enumerate() {
        let row = InputRef { node: LineageId(format!("source{domain}")), ..Default::default() };
        let (domain, slot) = (format!("group:{domain}"), format!("pos:{i}"));
        if keys(scope) > 0 {
            inputs.insert(CallSpec::group_slot(&domain, 0), row.at(0));
        }
        inputs.insert(slot.clone(), row.at(1));
        inputs.insert(domain.clone(), row);
        call.args.insert(slot.clone(), Arg::Input { value: Projection::Slot(slot), domain, delivery });
    }
    let mut fields = vec![Field::new("text", TypeSpec::Str)];
    if keys(scope) > 0 {
        fields.insert(0, Field { key: true, ..Field::new("user", TypeSpec::Str) });
    }
    let op = OpNode {
        id: LineageId("grouped".into()),
        kind: OpKind::Compute { shape: ComputeShape::Reduce, runtime: Runtime::Python, call: Box::new(call) },
        op_hash: "grouped-v1".into(),
        inputs,
        outputs: Map::from([(String::new(), fields)]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    };
    let unit = match scope {
        InvocationScope::Global => UnitRef::Global,
        _ => UnitRef::Bucket("part".into()),
    };
    Job::new(op, WorkKind::Bucketed, vec![AssignedUnit { unit, rows: Some(rows) }])
}

/// Serves each source in pages of one row and records which domain was read.
pub struct Host {
    sources: Vec<Vec<Row>>,
    pub order: Option<Vec<u32>>,
    pub spools: bool,
    reads: Arc<Mutex<Vec<String>>>,
}

impl Host {
    pub fn new(sources: &[Source<'_>]) -> Self {
        let sources = sources.iter().map(|rows| rows.to_vec()).collect();
        Self { sources, order: None, spools: true, reads: Arc::default() }
    }
    /// The domain of every page of values, as it was read.
    pub fn reads(&self) -> Vec<String> {
        self.reads.lock().unwrap().clone()
    }
}

pub fn page(slot: &str, rows: &[Row]) -> RecordBatch {
    let column: ArrayRef = if slot.contains(".by:") {
        Arc::new(StringArray::from_iter_values(rows.iter().map(|(key, _)| key)))
    } else if slot.starts_with("pos:") {
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|(_, value)| *value)))
    } else {
        let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
        return RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();
    };
    RecordBatch::try_from_iter([(slot, column)]).unwrap()
}

impl Streams for Host {
    type Input = BoxStream<'static, Result<RecordBatch>>;
    fn spool(&self, _: usize) -> Result<Box<dyn Lag>> {
        if self.spools { Ok(Box::<Spool>::default()) } else { Err(runtime("no spool here")) }
    }
    fn clock(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        let Read::Unit { slot, .. } = read else { panic!("no checkpoint is assigned") };
        // Every test gives argument `i` to domain `i`, or all of them to one.
        let digit = slot.trim_end_matches(".by:0").bytes().last().unwrap() - b'0';
        let domain = usize::from(digit).min(self.sources.len() - 1);
        let (slot, reads) = (slot.clone(), self.reads.clone());
        let pages = self.sources[domain].clone().into_iter().map(move |row| {
            if slot.starts_with("pos:") {
                reads.lock().unwrap().push(format!("group:{domain}"));
            }
            Ok(page(&slot, &[row]))
        });
        Ok(stream::iter(pages).boxed())
    }
    fn delivery_order(&self, _: &UnitRef, _: &str, _: usize) -> Result<Option<Vec<u32>>> {
        Ok(self.order.clone())
    }
    async fn literal(&self, _: Destination) -> Result<PortReceipt> {
        panic!("a group is not a literal")
    }
}

#[derive(Default)]
struct Spool(Map<usize, VecDeque<RecordBatch>>);
impl Lag for Spool {
    fn push(&mut self, slot: usize, page: RecordBatch) -> BoxFuture<'_, Result<()>> {
        self.0.entry(slot).or_default().push_back(page);
        Box::pin(std::future::ready(Ok(())))
    }
    fn pop(&mut self, slot: usize) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(std::future::ready(Ok(self.0.get_mut(&slot).and_then(VecDeque::pop_front))))
    }
    fn discard(&mut self, slot: usize) {
        self.0.remove(&slot);
    }
}

/// Pulls whole iterators in `order`, and leaves the others unread.
#[derive(Default)]
pub struct Worker {
    pub order: Vec<String>,
    pub calls: usize,
    pub forged: Option<String>,
}

impl Worker {
    pub fn pulling(order: &[&str]) -> Self {
        Self { order: order.iter().map(|slot| (*slot).into()).collect(), ..Self::default() }
    }
}

fn ints(batch: &RecordBatch) -> Vec<i64> {
    let column = batch.column(0).as_any().downcast_ref::<Int64Array>();
    column.map(|values| values.values().to_vec()).unwrap_or_default()
}

fn text(batch: &RecordBatch, column: usize) -> Vec<String> {
    let column = batch.column(column).as_any().downcast_ref::<StringArray>();
    column.map(|values| values.iter().map(|v| v.unwrap().to_owned()).collect()).unwrap_or_default()
}

type Scopes = Vec<(String, Vec<Vec<i64>>)>;

/// Scopes in the order in which their first rows appear, domain by domain.
fn scopes(inv: &Invocation<'_>, args: &[(String, String)], count: usize) -> Scopes {
    let mut scopes = Scopes::new();
    let (keyed, width) = match inv.call().scope {
        InvocationScope::Window { keys, count } => (keys > 0, count as usize),
        InvocationScope::Keyed { .. } => (true, usize::MAX),
        InvocationScope::Ranks { .. } if count > 1 => {
            let values = ints(&inv.batches()[&args[0].0]);
            let rank = |r| values.iter().copied().skip(r).step_by(count).collect();
            return (0..count).map(|r| (String::new(), vec![rank(r)])).collect();
        }
        _ => (false, usize::MAX),
    };
    let mut groups = Scopes::new();
    for (i, (slot, domain)) in args.iter().enumerate() {
        let values = ints(&inv.batches()[slot]);
        let names = if keyed {
            text(&inv.batches()[&CallSpec::group_slot(domain, 0)], 0)
        } else {
            vec![String::new(); values.len().max(1)]
        };
        // A lazy argument has no values yet, only the key of its call.
        for (row, name) in names.into_iter().enumerate() {
            let at = groups.iter().position(|(key, _)| *key == name).unwrap_or_else(|| {
                groups.push((name, vec![vec![]; args.len()]));
                groups.len() - 1
            });
            groups[at].1[i].extend(values.get(row));
        }
    }
    for (key, values) in groups {
        let windows = values.iter().map(|v| v.len().div_ceil(width)).max().unwrap_or(0).max(1);
        for w in 0..windows {
            let part = |v: &Vec<i64>| v.iter().copied().skip(w * width.min(v.len())).take(width).collect();
            scopes.push((key.clone(), values.iter().map(part).collect()));
        }
    }
    scopes
}

impl WorkerCall for Worker {
    async fn call(
        &mut self,
        mut inv: Invocation<'_>,
        out: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        let mut args: Vec<_> = (inv.call().args.iter())
            .filter_map(|(slot, arg)| match arg {
                Arg::Input { domain, .. } => Some((slot.clone(), domain.clone())),
                _ => None,
            })
            .collect();
        args.sort();
        let mut cursors = inv.take_cursors();
        let mut found = scopes(&inv, &args, out.scopes() as usize);
        for slot in &self.order {
            let Some(at) = args.iter().position(|(name, _)| name == slot) else { continue };
            while cursors.slots().any(|open| open == slot) {
                let (page, _) = cursors.pull(slot).await?;
                found[0].1[at].extend(ints(&page));
            }
        }
        assert_eq!(found.len() as u64, out.scopes());
        let schema = Arc::new(Schema::new(worker_fields(&inv.outputs()[""])?));
        for (parent, (key, values)) in found.into_iter().enumerate() {
            self.calls += 1;
            let list = |v: &Vec<i64>| v.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
            let rendered = values.iter().map(list).collect::<Vec<_>>().join("|");
            let mut columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec![rendered]))];
            if schema.fields().len() == 2 {
                let key = self.forged.clone().unwrap_or(key);
                columns.insert(0, Arc::new(StringArray::from(vec![key])));
            }
            let batch = RecordBatch::try_new(schema.clone(), columns).map_err(runtime)?;
            out.emit(Emission { group: None, parent: Some(parent as u64), port: None, batch }).await?;
        }
        Ok(())
    }
    fn cancelled(&self) -> bool {
        false
    }
    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
}

/// Keeps the scopes in order and checks that none is skipped or repeated.
#[derive(Default)]
pub struct Sink {
    pub pages: Vec<RecordBatch>,
    groups: Vec<Option<Hash>>,
    pub reused: u64,
}

impl Output for Sink {
    fn reused(&mut self, rows: u64) {
        self.reused += rows;
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        assert_eq!(item.parent, Some(self.pages.len() as u64));
        self.groups.push(item.group);
        self.pages.push(item.batch);
        Ok(())
    }
}

impl Sink {
    pub fn rows(&self) -> Vec<String> {
        let row = |b: &RecordBatch| (0..b.num_columns()).map(|c| text(b, c).join("")).collect::<Vec<_>>();
        self.pages.iter().map(|b| row(b).join(":")).collect()
    }
    /// The stable identity of each keyed scope.
    pub fn groups(&self) -> &[Option<Hash>] {
        &self.groups
    }
}

pub fn ready<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("in-memory inputs never wait"),
    }
}

pub fn run(job: &Job, host: &Host, worker: &mut Worker, sink: &mut Sink) -> Result<u64> {
    ready(execute(job.task(), host, worker, sink))
}
