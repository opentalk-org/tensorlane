//! Stored-view driver setup, worker slots, rank env, and stored-row voiding.
use crate::{cell::ADDR, engine::*, env::*, host::Host, procs::Slots, storage::*, zset::df as df_err};
use arrow_array::types::Int64Type;
use arrow_array::{RecordBatch, cast::AsArray};
use arrow_schema::Schema;
use df::arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use df::physical_plan::{stream::RecordBatchStreamAdapter, streaming::PartitionStream};
use df::{catalog::streaming::StreamingTable, error::DataFusionError as DfErr};
use fg_logic::ir::{LeaseIr, Name, Node as IrNode, OpSpec};
use fg_model::wire::{Env, Mark, Msg};
use fg_model::{Error, Result, ids::*, record::File};
use futures::{StreamExt, TryStreamExt, future::BoxFuture};
use lance::deps::datafusion as df;
use std::{collections::*, fs::File as FsFile, path::*, sync::Arc};
type Spilled = (PathBuf, Arc<Schema>, Vec<PosRange>);
type Live = (TableId, df::common::TableReference, Option<Arc<Schema>>, Vec<RecordBatch>, Vec<Spilled>);
type Out = Option<(TableId, u64)>;
type Rs<'a> = &'a [PosRange];
type OkB = Result<Vec<bool>>;
fn ex(e: impl std::fmt::Display) -> DfErr {
    DfErr::Execution(e.to_string())
}
#[derive(Debug)]
struct SpillStream(Arc<Schema>, Vec<Spilled>, Vec<RecordBatch>);
impl PartitionStream for SpillStream {
    fn schema(&self) -> &Arc<Schema> {
        &self.0
    }
    fn execute(&self, _: Arc<df::execution::TaskContext>) -> df::execution::SendableRecordBatchStream {
        let (sc, sc2) = (self.0.clone(), self.0.clone());
        let disk = self.1.clone().into_iter().flat_map(move |(p, _, vs)| {
            let sc = sc.clone();
            match FsFile::open(&p).map_err(ex).and_then(|f| StreamReader::try_new(f, None).map_err(ex)) {
                Ok(r) => Box::new(r.filter_map(move |b| {
                    let b = b.map_err(Error::from).and_then(|b| align(filter_voids(b, &vs)?, &sc));
                    b.map(|b| (b.num_rows() > 0).then_some(b)).transpose().map(|r| r.map_err(ex))
                })) as Box<dyn Iterator<Item = _> + Send>,
                Err(e) => Box::new(std::iter::once(Err(e))),
            }
        });
        let all = disk.chain(self.2.clone().into_iter().map(move |b| align(b, &sc2).map_err(ex)));
        Box::pin(RecordBatchStreamAdapter::new(self.0.clone(), futures::stream::iter(all)))
    }
}
/// Bounded streaming DataFusion SQL view driver (spills to Arrow IPC above `VIEW_MEM_BUDGET`).
pub(crate) async fn view(n: &Node, l: &Lease, ir: &LeaseIr, dir: &Path) -> Result<Vec<Box<dyn Driver>>> {
    let mut out: Vec<Box<dyn Driver>> = vec![];
    for name in &ir.run {
        let Some(IrNode::View { sql, params }) = ir.graph.nodes.get(name) else { continue };
        let Name::View(v) = name else { continue };
        let table = l.heads.iter().find(|h| h.0 == *v).map_or(l.table, |h| h.1);
        let output = l.lance.iter().find(|x| x.0 == table).map(|x| (table, x.1));
        let sql = fg_store::sqltext::rewrite(sql, &fg_store::sqltext::Params::from_json(params)?)?;
        let mut ctx = crate::zset::view_ctx(false)?;
        let stmt = ctx.state().sql_to_statement(&sql, &Default::default()).map_err(df_err)?;
        let par = {
            use df::sql::{
                parser::Statement::Statement as DfS,
                sqlparser::ast::{GroupByExpr, SetExpr, Statement::Query},
            };
            matches!(&stmt, DfS(b) if matches!(b.as_ref(), Query(q) if q.order_by.is_some() || matches!(q.body.as_ref(), SetExpr::Select(s) if matches!(&s.group_by, GroupByExpr::Expressions(e, _) if !e.is_empty()) || s.projection.iter().any(|p| matches!(p, df::sql::sqlparser::ast::SelectItem::UnnamedExpr(e) | df::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr: e, .. } if crate::zset::has_agg_or_window(e))))))
        };
        if par {
            ctx = crate::zset::view_ctx(true)?;
        }
        let row = |n: &Name| matches!(ir.graph.nodes.get(n), Some(IrNode::Rows { over: None, .. }));
        let w2s =
            |n: &Name| matches!(ir.graph.nodes.get(n), Some(IrNode::Writer { .. })) && ir.run.iter().any(row);
        let stream = (!l.options.follow
            && ir.run.iter().any(|r| r != name && (row(r) || w2s(r)) && ir.graph.deps(r).contains(name)))
        .then(Default::default);
        let follow = l.options.follow.then(|| (false, Vec::new()));
        let mut all_refs = vec![];
        for r in ctx.state().resolve_table_references(&stmt).map_err(df_err)? {
            let tn = r.schema().map_or(r.table().to_owned(), |s| format!("{s}.{}", r.table()));
            let &(_, t, head) = l
                .heads
                .iter()
                .find(|h| h.0 == tn)
                .ok_or_else(|| Error::Invalid(format!("no head of {tn}")))?;
            let sib = ir.run.iter().any(|rn| rn != name && rn.table() == Some(tn.as_str()));
            let is_live = !tn.contains('@')
                && (l.options.follow
                    || ((l.inputs.iter().any(|i| i.table == t) || sib) && !tn.starts_with("fg.")));
            all_refs.push((t, r, is_live, tn, head));
        }
        let inc_refs: Vec<_> = all_refs.iter().map(|x| (x.0, x.1.clone(), x.2)).collect();
        if stream.is_none()
            && let Some(inc) =
                crate::view_inc::try_build((n, l), (&ctx, &stmt, &sql), &inc_refs, (table, output))
        {
            out.push(inc);
            continue;
        }
        if stream.is_none()
            && let Some(t1) =
                crate::view_tier1::try_build((n, l), (&ctx, &stmt, &sql), &all_refs, (table, output))
        {
            out.push(t1);
            continue;
        }
        let mut live = vec![];
        for (t, r, is_live, tn, head) in all_refs {
            if is_live {
                live.push((t, r, None, vec![], vec![]));
                continue;
            }
            let hs = l.heads.iter().filter(|h| h.2.is_some()).zip(&l.lance);
            let lance = hs.into_iter().find(|(h, _)| h.0 == tn).map(|(_, x)| x.1).or(head);
            let st = &l.state;
            let lv = |f: &File| head.is_none_or(|v| f.version <= v && f.retired.is_none_or(|r| r as u64 > v));
            let files = st.files.iter().filter(|f| f.table_id == t && lv(f)).cloned().collect();
            let recipes = st.recipes.iter().filter(|rc| rc.table_id == t).cloned().collect();
            let dec = st.declared.iter().filter(|d| d.0 == t).map(|d| (d.1.clone(), d.2.clone())).collect();
            let p = provider(&n.store, t, lance, files, recipes, &dec, par).await?;
            let p = if tn.starts_with("fg.") { crate::storage::system_full(&tn, p)? } else { p };
            ctx.register_table(r, p).map_err(df_err)?;
        }
        let ids = (table, output, l.blocks.start, 0, 0, ctx, sql, 0, dir.to_path_buf());
        out.push(Box::new(SimpleViewDriver { ids, live, stream, follow }));
    }
    Ok(out)
}
struct SimpleViewDriver {
    ids: (TableId, Out, i64, u64, i64, df::prelude::SessionContext, String, usize, PathBuf),
    live: Vec<Live>,
    stream: Option<(BTreeSet<String>, VecDeque<String>)>,
    follow: Option<(bool, Vec<(FileId, u32)>)>,
}
impl SimpleViewDriver {
    fn spill(&mut self) -> Result<()> {
        for (t, _, emp, mem, spilled) in &mut self.live {
            let false = mem.is_empty() else { continue };
            let sc = merged_schema(emp, &[], mem)?;
            *emp = Some(sc.clone());
            self.ids.3 += 1;
            let path = self.ids.8.join(format!("view_{}_{}_{}.ipc", self.ids.0.0, t.0, self.ids.3));
            let f = FsFile::create(&path).map_err(|e| Error::Failed(format!("view spill: {e}")))?;
            let mut w = StreamWriter::try_new(std::io::BufWriter::new(f), &sc)?;
            std::mem::take(mem).into_iter().try_for_each(|b| Ok::<_, Error>(w.write(&align(b, &sc)?)?))?;
            w.finish()?;
            spilled.push((path, sc, vec![]));
        }
        (self.ids.7 = 0, Ok(())).1
    }
    async fn eval(&mut self, sink: &mut Sink, is_final: bool) -> Result<()> {
        let sort_join = self.live.len() >= 2 && self.stream.is_none();
        let left_mem = if sort_join { self.live[0].3.clone() } else { vec![] };
        let (drain, mut unlink) = ((is_final || self.live.len() == 1) && self.follow.is_none(), vec![]);
        for (_, r, empty, mem, sp) in &mut self.live {
            let (m, s) = if drain {
                let sz: usize = mem.iter().map(RecordBatch::get_array_memory_size).sum();
                self.ids.7 = self.ids.7.saturating_sub(sz);
                (unlink.extend(sp.iter().map(|x| x.0.clone())), (std::mem::take(mem), std::mem::take(sp))).1
            } else {
                (mem.clone(), sp.clone())
            };
            let sc = merged_schema(empty, &s, &m)?;
            let st: Arc<dyn PartitionStream> = Arc::new(SpillStream(sc.clone(), s, m));
            let tbl = Arc::new(StreamingTable::try_new(sc.clone(), vec![st]).map_err(df_err)?);
            *empty = Some(sc);
            drop(self.ids.5.deregister_table(r.clone()));
            self.ids.5.register_table(r.clone(), tbl).map_err(df_err)?;
        }
        let need_empty = is_final && self.stream.as_ref().is_none_or(|s| s.0.is_empty());
        let (mut max_pos, mut emitted) = (None, false);
        let empty_sc = match self.ids.5.sql(&self.ids.6).await {
            Ok(f) => {
                let sc = Arc::new(f.schema().as_arrow().clone());
                let mut rows = f.execute_stream().await.map_err(df_err)?;
                const VIEW_CHUNK_ROWS: usize = 131_072;
                const VIEW_CHUNK_BYTES: usize = 64 << 20;
                let (mut buf, mut buf_rows, mut buf_bytes, mut done) = (Vec::new(), 0usize, 0usize, false);
                while !done {
                    while let Some(b) = rows.try_next().await.map_err(df_err)? {
                        if b.num_rows() == 0 {
                            continue;
                        }
                        buf_rows += b.num_rows();
                        buf_bytes += b.get_array_memory_size();
                        buf.push(b);
                        if !sort_join && (buf_rows >= VIEW_CHUNK_ROWS || buf_bytes >= VIEW_CHUNK_BYTES) {
                            break;
                        }
                    }
                    if buf.is_empty() {
                        break;
                    }
                    if sort_join || (buf_rows < VIEW_CHUNK_ROWS && buf_bytes < VIEW_CHUNK_BYTES) {
                        done = true;
                    }
                    let mut pending = std::mem::take(&mut buf);
                    (buf_rows, buf_bytes) = (0, 0);
                    let all = if pending.len() == 1 {
                        pending.pop().unwrap()
                    } else {
                        df::arrow::compute::concat_batches(&pending[0].schema(), &pending)?
                    };
                    let b =
                        if sort_join { crate::lazy_bucket::sort_by_left_pos(all, &left_mem)? } else { all };
                    let b = ensure_sys_cols(&b, self.ids.2, &mut self.ids.4)?;
                    let b = self.stream.as_mut().map_or(Ok(b.clone()), |s| dedup_emitted(&b, s))?;
                    if b.num_rows() == 0 {
                        continue;
                    }
                    emitted = true;
                    if self.stream.is_some()
                        && !is_final
                        && let Some(p) = (b.num_rows() > 0).then(|| b.column_by_name("_pos")).flatten()
                    {
                        max_pos = max_pos.max(Pos::from_arrow(p.as_list::<i32>())?.into_iter().max());
                    }
                    let written = crate::ranks::emit_view_batch(sink, &b).await?;
                    if let Some((_, ef)) = &mut self.follow {
                        ef.extend(written);
                    }
                }
                sc
            }
            Err(e) if e.to_string().contains("__fg_type") || self.ids.6.contains("__fg_type") => sys_schema(),
            Err(e) => return Err(df_err(e)),
        };
        if !emitted && need_empty {
            let b = ensure_sys_cols(&RecordBatch::new_empty(empty_sc), self.ids.2, &mut self.ids.4)?;
            let file = sink.rows(&b).await?;
            sink.downstream(Msg::Rows { batch: crate::sink::addressed((file, 0), &b)?, file }).await;
        }
        if let Some(p) = max_pos.filter(|_| self.stream.is_some() && !is_final) {
            sink.downstream(Msg::Mark(Mark::Advanced(p))).await;
        }
        (unlink.iter().for_each(|p| drop(std::fs::remove_file(p))), Ok(())).1
    }
}
impl Driver for SimpleViewDriver {
    fn inputs(&self) -> Vec<InputSpec> {
        self.live.iter().map(|x| InputSpec { table: x.0, ordered: true, columns: vec![] }).collect()
    }
    fn writes(&self) -> Option<TableId> {
        Some(self.ids.0)
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match ev.msg {
                Msg::Rows { batch: b, file } => {
                    sink.read(&[file]);
                    let Some(x) = self.live.iter_mut().find(|x| x.0 == ev.table) else { return Ok(()) };
                    let true = b.num_rows() > 0 else { return (x.2.get_or_insert(b.schema()), Ok(())).1 };
                    self.ids.7 += b.get_array_memory_size();
                    x.3.push(b);
                    (self.ids.7 > (64 << 20)).then(|| self.spill()).transpose()?;
                    if let Some((dirty, _)) = &mut self.follow {
                        *dirty = true;
                    } else if self.stream.is_some() {
                        self.eval(sink, false).await?;
                    }
                }
                Msg::Void(rs) if !rs.is_empty() => {
                    let Some(x) = self.live.iter_mut().find(|x| x.0 == ev.table) else { return Ok(()) };
                    x.2 = x.2.take().or_else(|| x.3.first().map(RecordBatch::schema));
                    let old: usize = x.3.iter().map(RecordBatch::get_array_memory_size).sum();
                    let kept: Vec<_> = x.3.drain(..).map(|b| filter_voids(b, &rs)).collect::<Result<_>>()?;
                    x.3 = kept.into_iter().filter(|b| b.num_rows() > 0).collect();
                    let new: usize = x.3.iter().map(RecordBatch::get_array_memory_size).sum();
                    self.ids.7 = self.ids.7.saturating_sub(old) + new;
                    x.4.iter_mut().for_each(|s| s.2.extend(rs.iter().cloned()));
                    if let Some((dirty, _)) = &mut self.follow {
                        *dirty = true;
                    }
                }
                _ => {}
            }
            Ok(())
        })
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let Some((dirty, emitted)) = &mut self.follow else { return Ok(()) };
            if !std::mem::replace(dirty, false) {
                return Ok(());
            }
            let prev = std::mem::take(emitted);
            if self.ids.1.is_some() {
                let all = vec![PosRange { lo: Pos(vec![]), hi: None }];
                void_stored(sink, self.ids.1.take(), &all, |_| true).await?;
            }
            for (fid, n) in prev {
                sink.void(fid, (0..n).collect());
            }
            self.eval(sink, false).await
        })
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.stream.is_none() && self.ids.1.is_some() {
                let all = vec![PosRange { lo: Pos(vec![]), hi: None }];
                void_stored(sink, self.ids.1.take(), &all, |_| true).await?;
                sink.downstream(Msg::Void(all)).await;
            }
            if self.stream.as_ref().is_none_or(|s| s.0.is_empty()) {
                self.eval(sink, true).await?;
            }
            (sink.downstream(Msg::Mark(Mark::End)).await, Ok(())).1
        })
    }
}
pub(crate) use crate::loop_run::{align, dedup_emitted, ensure_sys_cols, filter_voids, sys_schema};
pub(crate) use crate::writer::merged_schema;
pub(crate) fn under(rank: i64, r: PosRange) -> PosRange {
    let p = |p: Pos| Pos([&[rank][..], &p.0].concat());
    PosRange { lo: p(r.lo), hi: Some(r.hi.map(p).unwrap_or(Pos(vec![rank + 1]))) }
}
pub(crate) async fn slots(nd: &Node, l: &Lease, op: &OpSpec, n: usize, warm: bool) -> Result<Slots<'static>> {
    if let Err(e) = nd.host.guard.admit(&op.name, &op.op_key) {
        return refusing(e.to_string()).await;
    }
    let def = crate::env::select(&l.env.workers, &op.name)?;
    let lazy = !matches!(EnvSpec::parse(def.and_then(|d| d.env.as_deref()))?, EnvSpec::Client);
    let name = def.map(|d| d.name.clone()).or_else(|| op.exec.profile.as_ref().map(|_| op.name.clone()));
    let (host, client, rs) = (nd.host.clone(), nd.procs.interpreter(&op.lang), ranks(&l.region));
    let (launch_rs, call_rs) = if op.lang == "python" { (vec![], rs) } else { (rs, vec![]) };
    let env = (nd.store.clone(), l.env.clone(), op.clone(), client, launch_rs);
    let at: Arc<Launched> = Arc::new((host.clone(), env, Default::default()));
    if !lazy && warm {
        launched(&at).await?;
    }
    let (p, lang) = (nd.procs.clone(), op.lang.clone());
    let start: crate::procs::Start = Box::new(move || {
        let (p, lang, at) = (p.clone(), lang.clone(), at.clone());
        Box::pin(async move {
            let l = launched(&at).await?;
            crate::ranks::prewarm(&p, &lang, &l);
            p.take_in(&lang, &l).await
        })
    });
    let (p, g, sc) = (nd.procs.clone(), host.gate.clone(), nd.procs.shared.clone());
    let s =
        Slots::starting(n.max(1), usize::from(!lazy && warm), start).depth(op.exec.concurrency.max(1) * 4);
    let s = s.blobs(nd.store.clone(), nd.puts.clone()).tmp(host.tmp.clone());
    let s = s.pooled(p).gate(g).scaled(sc, name).op(&op.name).env(call_rs);
    (crate::stamp::init(op)?.into_iter().for_each(|i| s.instance(i.instance, i)), Ok(s)).1
}
type EnvArgs = (fg_store::objstore::Store, Env, OpSpec, String, Vec<(String, String)>);
type Launched = (Arc<Host>, EnvArgs, tokio::sync::OnceCell<(Launch, Vec<Held>)>);
async fn launched((host, (store, env, op, client, ranks), once): &Launched) -> Result<Launch> {
    let f = || async {
        let (mut l, held) = host.launch(store, env, op, client).await?;
        (l.vars.extend(ranks.iter().cloned()), Ok::<_, Error>((l, held))).1
    };
    Ok(once.get_or_try_init(f).await?.0.clone())
}
async fn refusing(why: String) -> Result<Slots<'static>> {
    let (slot, worker) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await?;
    tokio::spawn(async move {
        while let Some(c) = worker.accept().await {
            let m = why.clone();
            let e = Msg::Error { type_name: "PermissionDenied".into(), message: m, traceback: "".into() };
            tokio::spawn(async move { (drop(c.recv().await), drop(c.send(e).await)) });
        }
    });
    Ok(Slots::over(vec![slot]))
}
pub(crate) use crate::zset::{ranks, slice_in_range, span_overlaps};
fn addr_pos(b: &RecordBatch) -> Result<(&[u64], &arrow_array::ListArray)> {
    let bad = || Error::Invalid("a scan without _rowaddr or _pos".into());
    let (a, p) = b.column_by_name(ADDR).zip(b.column_by_name("_pos")).ok_or_else(bad)?;
    Ok((a.as_primitive::<arrow_array::types::UInt64Type>().values(), p.as_list::<i32>()))
}
pub(crate) async fn void_stored_hits(s: &mut Sink, o: Out, r: Rs<'_>, mut f: impl FnMut(u64) -> bool) -> OkB {
    let mut hs = vec![false; r.len()];
    let Some((t, v)) = o.filter(|_| !r.is_empty()) else { return Ok(hs) };
    if let Some((_, files)) = s.own_lance.get(&t).cloned() {
        let frags: Vec<_> = files.iter().filter(|x| span_overlaps(x, r)).map(|x| x.id).collect();
        let false = frags.is_empty() else { return Ok(hs) };
        let rdr = Arc::new(FragmentReader::open(&s.store, t, v, files, (vec![], &BTreeMap::new())).await?);
        let mut by_lo: Vec<_> = r.iter().enumerate().collect();
        by_lo.sort_by_key(|x| &x.1.lo);
        let disj = by_lo.windows(2).all(|w| w[0].1.hi.as_ref().is_some_and(|h| h <= &w[1].1.lo));
        let cols: BTreeSet<String> = ["_pos".into()].into();
        let futs = frags.into_iter().map(|fid| {
            let (rdr, cols, by_lo) = (rdr.clone(), cols.clone(), &by_lo);
            async move {
                let (mut rows, mut found) = (rdr.read(fid, Some(&cols)).await?, vec![]);
                while let Some(b) = rows.try_next().await? {
                    let (addrs, list) = addr_pos(&b)?;
                    let (v, o) = (list.values().as_primitive::<Int64Type>().values(), list.value_offsets());
                    for (i, &a) in addrs.iter().enumerate() {
                        let p = &v[o[i] as usize..o[i + 1] as usize];
                        let k = by_lo.partition_point(|(_, r)| r.lo.0.as_slice() <= p);
                        let ms = by_lo[..k].iter().rev().take(if disj { 1 } else { k });
                        found.extend(ms.filter(|(_, r)| slice_in_range(p, r)).map(|&(idx, _)| (a, idx)));
                    }
                }
                Ok::<_, Error>((fid, found))
            }
        });
        for (fid, fs) in futures::stream::iter(futs).buffer_unordered(16).try_collect::<Vec<_>>().await? {
            let o: Vec<_> =
                fs.into_iter().filter_map(|(a, i)| (hs[i] = true, f(a).then_some(a as u32)).1).collect();
            let _ = (!o.is_empty()).then(|| s.void(fid, o));
        }
        return Ok(hs);
    }
    for (idx, range) in r.iter().enumerate() {
        let mut rows = scan_after(&s.store, t, v, Some(&range.lo), &[ADDR, "_pos"]).await?;
        let mut gone: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
        'scan: while let Some(b) = rows.try_next().await? {
            let (addrs, list) = addr_pos(&b)?;
            for (&a, p) in addrs.iter().zip(Pos::from_arrow(list)?) {
                let true = range.contains(&p) else { break 'scan };
                let true = (hs[idx] = true, f(a)).1 else { continue };
                gone.entry(FileId(a >> 32)).or_default().push(a as u32);
            }
        }
        gone.into_iter().for_each(|(fid, o)| s.void(fid, o));
    }
    Ok(hs)
}
pub(crate) async fn void_stored(s: &mut Sink, o: Out, r: Rs<'_>, f: impl FnMut(u64) -> bool) -> Result<()> {
    void_stored_hits(s, o, r, f).await.map(drop)
}
