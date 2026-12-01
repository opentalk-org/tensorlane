//! The drivers of a lease besides the Cell driver and the chain drivers (`calls`): a stored
//! view's and a writer's, and the worker slots of an op.

use crate::cell::ADDR;
use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::env::{EnvSpec, Held, Launch};
use crate::host::Host;
use crate::procs::{Slots, Start};
use crate::spill::Spill;
use crate::stored::{LazyView, Pending};
use crate::zset::df;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StringArray, cast::AsArray, types::UInt64Type};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_logic::ir::{LeaseIr, Name, OpSpec};
use fg_model::ids::{FileId, Pos, PosRange, TableId};
use fg_model::record::{File, Recipe};
use fg_model::wire::{Env, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::StreamExt;
use futures::future::BoxFuture;
use lance::deps::datafusion::catalog::TableProvider;
use std::path::Path;
use std::sync::Arc;

/// The View driver of a lease's stored view, if it runs one. The tables its SQL reads that the lease
/// follows (all in a batch or `follow=True` lease) are live inputs; the others are fixed sides at
/// the lease version. It spills under `dir`, the lease's own directory.
pub(crate) async fn view(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    dir: &Path,
) -> Result<Option<Box<dyn Driver>>> {
    let view = ir.run.iter().find_map(|n| match (n, ir.graph.nodes.get(n)) {
        (Name::View(v), Some(fg_logic::ir::Node::View { sql, params })) => Some((v, sql, params)),
        _ => None,
    });
    let Some((v, sql, params)) = view else { return Ok(None) };
    // A loop lease writes several tables: the view's own is not always the lease's.
    let mine = lease.heads.iter().find(|h| h.0 == *v).map_or(lease.table, |h| h.1);
    // Parameters bound and `t FOR VERSION AS OF v` read as table `t@v`, a fixed side.
    let sql = &fg_store::sql::rewrite(sql, &fg_store::sql::Params::from_json(params)?)?;
    let (ctx, mut live, mut tables) = (crate::zset::session(), vec![], vec![]);
    let datasets = Arc::new(lance::deps::datafusion::catalog::MemorySchemaProvider::new());
    ctx.catalog("datafusion").expect("the default catalog").register_schema("fg", datasets).map_err(df)?;
    let statement = ctx.state().sql_to_statement(sql, &Default::default()).map_err(df)?;
    for r in ctx.state().resolve_table_references(&statement).map_err(df)? {
        // `t`, `t@v`, or a system dataset's `fg.errors`.
        let name = &r.schema().map_or(r.table().to_owned(), |s| format!("{s}.{}", r.table()))[..];
        let head = lease.heads.iter().find(|h| h.0 == name);
        let &(_, t, head) = head.ok_or_else(|| Error::Invalid(format!("the lease has no head of {name}")))?;
        let at = (t, lance(lease, name).or(head));
        let (state, store) = (&lease.state, &node.store);
        let read = |f: &&File| {
            f.table_id == t && head.is_none_or(|v| f.version <= v && f.retired.is_none_or(|r| r as u64 > v))
        };
        let files = state.files.iter().filter(read).cloned().collect();
        let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
        let declared =
            state.declared.iter().filter(|d| d.0 == t).map(|d| (d.1.clone(), d.2.clone())).collect();
        let followed =
            lease.inputs.is_empty() || lease.options.follow || lease.inputs.iter().any(|i| i.table == t);
        // A pinned read is fixed; a system dataset too, unless the job follows it.
        match followed && !name.contains('@') && (lease.options.follow || !name.contains('.')) {
            true => live.push((name.to_owned(), schema(store, at, (files, recipes), &declared).await?)),
            false => {
                let fixed = fg_store::tables::provider(store, t, at.1, files, recipes, &declared).await?;
                let fixed =
                    if name.starts_with("fg.") { fg_store::system::full(name, fixed)? } else { fixed };
                drop(ctx.register_table(r.clone(), fixed).map_err(df)?)
            }
        }
        tables.extend(live.last().filter(|l| l.0 == name).map(|_| t));
    }
    let local = object_store::local::LocalFileSystem::new_with_prefix(dir).map_err(df)?;
    let store = Store::new(Arc::new(local), &format!("file://{}", dir.display()))?;
    let spill = Spill { store, dir: "spill".into(), budget: crate::view::BUDGET };
    let (sql, block, held) = (sql.clone(), lease.blocks.start, (vec![], 0));
    let own = before(node, lease, mine).await?;
    let finite = (!lease.options.follow).then(|| dir.to_path_buf());
    let pending = Some(Pending { ctx, sql, live, block, spill, held, own, finite });
    let mut lazy = LazyView { tables, pending, built: None, writes: (mine != lease.table).then_some(mine) };
    lazy.build(false).await?; // no event held yet
    Ok(Some(Box::new(lazy)))
}

/// The Lance version under the lease's head of `name` (`facts::lance` lists one per head that has
/// a version, in order).
fn lance(lease: &Lease, name: &str) -> Option<u64> {
    let versioned = lease.heads.iter().filter(|h| h.2.is_some());
    versioned.zip(&lease.lance).find(|(h, _)| h.0 == name).map(|(_, l)| l.1)
}

/// The view's table with row addresses at the lease version, `None` before its first version.
async fn before(node: &Node, lease: &Lease, t: TableId) -> Result<Option<Arc<dyn TableProvider>>> {
    let Some(&(_, _, Some(head))) = lease.heads.iter().find(|h| h.1 == t) else { return Ok(None) };
    let lance = lance(lease, &lease.heads.iter().find(|h| h.1 == t).expect("found").0).unwrap_or(head);
    let state = &lease.state;
    let files = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
    let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
    Ok(Some(fg_store::tables::addressed_provider(&node.store, t, Some(lance), files, recipes).await?))
}

/// The schema of `t` as the feed reads it (its first live fragment's, from the manifest); `None`
/// while it has none or a column with no cell yet, whose type the first rows give.
async fn schema(
    store: &Store,
    (t, lance): (TableId, Option<u64>),
    (files, r): (Vec<File>, Vec<Recipe>),
    declared: &std::collections::BTreeMap<String, String>,
) -> Result<Option<SchemaRef>> {
    let first = files.iter().find(|f| f.id == f.fragment && f.retired.is_none()).map(|f| f.id);
    let (Some(v), Some(first)) = (lance, first) else { return Ok(None) };
    let s = fg_store::tables::fragment_schema(store, t, v, first, files, r, declared).await?;
    Ok(Some(s).filter(|s| s.fields().iter().all(|f| !crate::stored::untyped(f.data_type()))))
}

/// The copying writers a lease runs: each copies the rows of its source table into the lease's
/// table. An unnamed op output is no copy: its op writes the table itself (`stages::expansion`).
pub(crate) fn writers(lease: &Lease, ir: &LeaseIr) -> Result<Vec<Box<dyn Driver>>> {
    let mut out: Vec<Box<dyn Driver>> = vec![];
    for name in &ir.run {
        let (Name::Writer { source, .. }, Some(fg_logic::ir::Node::Writer { column, rank })) =
            (name, ir.graph.nodes.get(name))
        else {
            continue;
        };
        if column.is_some() {
            return Err(Error::Invalid("column writers are not run by nodes yet".into()));
        }
        if ir.run.contains(&Name::Rows(source.clone())) {
            continue;
        }
        let head = lease.heads.iter().find(|h| &h.0 == source);
        let t = head.ok_or_else(|| Error::Invalid(format!("the lease has no head of {source}")))?.1;
        let rank = rank.ok_or_else(|| Error::Invalid(format!("writer {source} has no rank")))?;
        let output = lease.lance.iter().find(|l| l.0 == lease.table).map(|l| (lease.table, l.1));
        out.push(Box::new(Writer { source: t, name: source.clone(), rank, output, sent: vec![] }));
    }
    Ok(out)
}

/// Source range `r` under `[rank]`.
pub(crate) fn under(rank: i64, r: PosRange) -> PosRange {
    let prefixed = |p: Pos| Pos([&[rank][..], &p.0].concat());
    let hi = r.hi.map(prefixed).unwrap_or(Pos(vec![rank + 1]));
    PosRange { lo: prefixed(r.lo), hi: Some(hi) }
}

/// Writer `name` copying table `source`: each row at `[rank] ++ its source _pos`, with the
/// source's columns but `_rowaddr` and the `__fg_*` fields but its row stamp `__fg_h`, `_id` qualified as `name/_id`,
/// `_parent` the source `_id`, and `_source = name`. A source void voids the copies under
/// `[rank]`: those sent in this lease (rows committed before it were voided at its start).
struct Writer {
    source: TableId,
    name: String,
    rank: i64,
    output: Option<(TableId, u64)>,
    /// The rows this lease wrote: positions per file.
    sent: Vec<(FileId, Vec<Pos>)>,
}

impl Writer {
    /// Voids every row committed under `[rank]` before the first copy: each run copies its
    /// source whole, so a redefined or edited source replaces the writer's rows.
    async fn clear(&mut self, sink: &mut Sink) -> Result<()> {
        if self.output.is_some() {
            let all = vec![PosRange { lo: Pos(vec![self.rank]), hi: Some(Pos(vec![self.rank + 1])) }];
            self.void(&all, sink).await?;
            self.output = None;
            sink.downstream(Msg::Void(all)).await;
        }
        Ok(())
    }

    async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        self.clear(sink).await?;
        match ev.msg {
            Msg::Rows { batch, file } => {
                sink.read(&[file]);
                let rows = self.ranked(&batch)?;
                if rows.num_rows() > 0 {
                    let file = sink.rows(&rows).await?;
                    let list = rows.column_by_name("_pos").map(|c| c.as_any().downcast_ref::<ListArray>());
                    if let Some(Some(list)) = list {
                        self.sent.push((file, Pos::from_arrow(list)?));
                    }
                    sink.downstream(Msg::Rows { batch: crate::sink::addressed((file, 0), &rows)?, file })
                        .await;
                }
            }
            Msg::Void(ranges) if ranges.is_empty() => {}
            Msg::Void(ranges) => {
                let ranges: Vec<PosRange> = ranges.into_iter().map(|r| under(self.rank, r)).collect();
                self.void(&ranges, sink).await?;
                sink.downstream(Msg::Void(ranges)).await;
            }
            _ => {} // its source's marks: positions not under `[rank]`; the lease's edge ends it
        }
        Ok(())
    }

    async fn void(&mut self, ranges: &[PosRange], sink: &mut Sink) -> Result<()> {
        let within = |p: &Pos| ranges.iter().any(|r| r.contains(p));
        for (file, pos) in &self.sent {
            let gone: Vec<u32> = (0..pos.len() as u32).filter(|i| within(&pos[*i as usize])).collect();
            if !gone.is_empty() {
                sink.void(*file, gone);
            }
        }
        void_stored(sink, self.output, ranges, |_| true).await
    }

    /// `batch`'s copied columns, `_pos` under prefix `[rank]`, `_id` qualified, `_parent` and
    /// `_source`.
    fn ranked(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let fg = |n: &str| n.starts_with("__fg_") && n != "__fg_h"; // a copy keeps its source's row stamp
        let skip = |n: &str| n == ADDR || fg(n) || n == "_source" || n == "_parent";
        let mut fields: Vec<Arc<Field>> = vec![];
        let mut columns: Vec<ArrayRef> = vec![];
        for (f, c) in schema.fields().iter().zip(batch.columns()).filter(|(f, _)| !skip(f.name())) {
            let c = match f.name().as_str() {
                "_pos" => {
                    let list = c.as_any().downcast_ref::<ListArray>();
                    let list = list.ok_or_else(|| Error::Invalid("_pos is not a position list".into()))?;
                    let pos =
                        Pos::from_arrow(list)?.into_iter().map(|p| Pos([&[self.rank][..], &p.0].concat()));
                    Arc::new(Pos::to_arrow(&pos.collect::<Vec<_>>())) as ArrayRef
                }
                "_id" => {
                    fields.push(Arc::new(Field::new("_parent", DataType::Utf8, true)));
                    columns.push(c.clone());
                    let ids =
                        c.as_string::<i32>().iter().map(|id| id.map(|id| format!("{}/{id}", self.name)));
                    Arc::new(StringArray::from_iter(ids)) as ArrayRef
                }
                _ => c.clone(),
            };
            fields.push(f.clone());
            columns.push(c);
        }
        let n = batch.num_rows();
        fields.push(Arc::new(Field::new("_source", DataType::Utf8, true)));
        columns.push(Arc::new(StringArray::from_iter_values(std::iter::repeat_n(&self.name, n))));
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(n));
        Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)?)
    }
}

impl Driver for Writer {
    fn inputs(&self) -> Vec<InputSpec> {
        vec![InputSpec { table: self.source, ordered: true, columns: vec![] }]
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.on(ev, sink))
    }
    fn round<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.clear(sink))
    }
}

/// `n` worker slots of `op` under the lease's env; a class op's calls run on its `Init`. An op
/// this host's policy refuses gets slots that fail each call, so only its rows fail.
pub(crate) async fn slots(
    node: &Node,
    lease: &Lease,
    op: &fg_logic::ir::OpSpec,
    n: usize,
) -> Result<crate::procs::Slots<'static>> {
    if let Err(refused) = node.host.guard.admit(&op.name, &op.op_key) {
        return refusing(refused.to_string()).await;
    }
    let slots = worker_slots(node, lease, op, n).await?.op(&op.name);
    if let Some(init) = crate::stamp::init(op)? {
        slots.instance(init.instance, init);
    }
    Ok(slots)
}

/// `n` worker slots for `op` under the lease's env (and rank, `ranks`): processes started as
/// `Host::launch` says, at most `concurrency` × 4 open calls each, a `TMPDIR` per call, new calls
/// held while the node is over its budget, and a lost worker replaced. They start while the lease
/// reads its input, but a worker env is built at the first call, so a stage that only hits builds
/// none.
async fn worker_slots(node: &Node, lease: &Lease, op: &OpSpec, n: usize) -> Result<Slots<'static>> {
    let def = crate::env::select(&lease.env.workers, &op.name)?;
    let lazy = !matches!(EnvSpec::parse(def.and_then(|d| d.env.as_deref()))?, EnvSpec::Client);
    let name = def.map(|d| d.name.clone()).or_else(|| op.exec.profile.as_ref().map(|_| op.name.clone()));
    let (host, client, ranks) = (node.host.clone(), node.procs.interpreter(&op.lang), ranks(&lease.region));
    let env = (node.store.clone(), lease.env.clone(), op.clone(), client, ranks);
    let at: Arc<Launched> = Arc::new((host.clone(), env, tokio::sync::OnceCell::new()));
    if !lazy {
        launched(&at).await?;
    }
    let (procs, lang) = (node.procs.clone(), op.lang.clone());
    let start: Start = Box::new(move || {
        let (procs, lang, at) = (procs.clone(), lang.clone(), at.clone());
        Box::pin(async move { procs.take_in(&lang, &launched(&at).await?).await })
    });
    let new = if lazy { Slots::lazy } else { Slots::starting };
    let slots = new(n.max(1), start).depth(op.exec.concurrency.max(1) * 4);
    let slots = slots.blobs(node.store.clone(), node.puts.clone()).tmp(host.tmp.clone());
    let slots = slots.pooled(node.procs.clone());
    Ok(slots.gate(host.gate.clone()).scaled(node.procs.shared.clone(), name))
}

/// A stage's `Host::launch` arguments and, once it ran, its launch and the env it holds.
type Launched = (
    Arc<Host>,
    (Store, Env, OpSpec, String, Vec<(String, String)>),
    tokio::sync::OnceCell<(Launch, Vec<Held>)>,
);

async fn launched((host, (store, env, op, client, ranks), once): &Launched) -> Result<Launch> {
    let launch = || async {
        let (mut launch, held) = host.launch(store, env, op, client).await?;
        launch.vars.extend(ranks.iter().cloned());
        Ok::<_, Error>((launch, held))
    };
    Ok(once.get_or_try_init(launch).await?.0.clone())
}

/// Slots with no process whose calls fail as `PermissionDenied: why`.
async fn refusing(why: String) -> Result<crate::procs::Slots<'static>> {
    let (slot, worker) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await?;
    tokio::spawn(async move {
        while let Some(call) = worker.accept().await {
            let message = why.clone();
            tokio::spawn(async move {
                drop(call.recv().await);
                let (type_name, traceback) = ("PermissionDenied".into(), String::new());
                drop(call.send(Msg::Error { type_name, message, traceback }).await);
            });
        }
    });
    Ok(crate::procs::Slots::over(vec![slot]))
}

/// The environment of a `count=N` rank (core-model §4): `RANK`, `WORLD_SIZE`, `LOCAL_RANK` (ranks
/// before it on its host), `PEERS` (`host:port` by rank) and rank 0's `MASTER_ADDR`/`MASTER_PORT`.
pub(crate) fn ranks(region: &fg_model::wire::Region) -> Vec<(String, String)> {
    let (Some((rank, world)), Some(master)) = (region.rank, region.peers.first()) else { return vec![] };
    let host = |p: &String| p.rsplit_once(':').map_or(p.clone(), |(h, _)| h.to_string());
    let mine = region.peers.get(rank as usize).map(host);
    let local = region.peers[..rank as usize].iter().filter(|p| Some(host(p)) == mine).count();
    let (addr, port) = master.rsplit_once(':').unwrap_or((master, ""));
    [
        ("RANK", rank.to_string()),
        ("WORLD_SIZE", world.to_string()),
        ("LOCAL_RANK", local.to_string()),
        ("PEERS", region.peers.join(",")),
        ("MASTER_ADDR", addr.to_string()),
        ("MASTER_PORT", port.to_string()),
    ]
    .map(|(k, v)| (k.to_string(), v))
    .into()
}

/// Voids the rows of `output` (a table at a version) in `ranges` that `new` admits (once each).
pub(crate) async fn void_stored(
    sink: &mut Sink,
    output: Option<(TableId, u64)>,
    ranges: &[PosRange],
    mut new: impl FnMut(u64) -> bool,
) -> Result<()> {
    let Some((t, v)) = output else { return Ok(()) };
    for range in ranges {
        let mut rows =
            fg_store::tables::scan_after(&sink.store, t, v, Some(&range.lo), &[ADDR, "_pos"]).await?;
        let mut gone: std::collections::BTreeMap<FileId, Vec<u32>> = Default::default();
        'scan: while let Some(batch) = rows.next().await {
            let (batch, bad) = (batch?, || Error::Invalid("a scan without _rowaddr or _pos".into()));
            let (addrs, pos) =
                batch.column_by_name(ADDR).zip(batch.column_by_name("_pos")).ok_or_else(bad)?;
            for (a, p) in
                addrs.as_primitive::<UInt64Type>().values().iter().zip(Pos::from_arrow(pos.as_list::<i32>())?)
            {
                if !range.contains(&p) {
                    break 'scan;
                }
                if new(*a) {
                    gone.entry(FileId(a >> 32)).or_default().push(*a as u32);
                }
            }
        }
        gone.into_iter().for_each(|(f, offsets)| sink.void(f, offsets));
    }
    Ok(())
}
