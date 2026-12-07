//! Stored-view driver setup, worker slots, rank env, and stored-row voiding.

use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::env::{EnvSpec, Held, Launch};
use crate::procs::{Slots, Start};
use crate::{cell::ADDR, host::Host};
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use fg_logic::ir::{LeaseIr, Name, Node as IrNode, OpSpec};
use fg_model::ids::{FileId, Pos, PosRange, TableId, pos_type};
use fg_model::wire::{Env, Mark, Msg};
use fg_model::{Error, Result, record::File};
use fg_store::tables::{FragmentReader, provider, scan_after};
use futures::{StreamExt, TryStreamExt, future::BoxFuture};
use lance::deps::datafusion::arrow::compute::{cast, filter_record_batch};
use lance::deps::datafusion::prelude::{SessionConfig, SessionContext};
use lance::deps::datafusion::{catalog::MemorySchemaProvider, common::TableReference, datasource::MemTable};
use std::collections::{BTreeMap, BTreeSet};
use std::{path::Path, sync::Arc};

fn df_err(e: lance::deps::datafusion::error::DataFusionError) -> Error {
    Error::Invalid(format!("view: {e}"))
}

/// Compact DataFusion SQL view driver (replaces the 2,700L Z-set view engine).
pub(crate) async fn view(n: &Node, l: &Lease, ir: &LeaseIr, _: &Path) -> Result<Vec<Box<dyn Driver>>> {
    let mut out: Vec<Box<dyn Driver>> = vec![];
    for name in &ir.run {
        let (Name::View(v), Some(IrNode::View { sql, params })) = (name, ir.graph.nodes.get(name)) else {
            continue;
        };
        let table = l.heads.iter().find(|h| h.0 == *v).map_or(l.table, |h| h.1);
        let output = l.lance.iter().find(|x| x.0 == table).map(|x| (table, x.1));
        let sql = fg_store::sql::rewrite(sql, &fg_store::sql::Params::from_json(params)?)?;
        let cfg = SessionConfig::new()
            .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false)
            .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
        let ctx = SessionContext::new_with_config(cfg);
        let fg = Arc::new(MemorySchemaProvider::new());
        ctx.catalog("datafusion").unwrap().register_schema("fg", fg).map_err(df_err)?;
        let stmt = ctx.state().sql_to_statement(&sql, &Default::default()).map_err(df_err)?;
        let mut live = vec![];
        for r in ctx.state().resolve_table_references(&stmt).map_err(df_err)? {
            let tn = r.schema().map_or(r.table().to_owned(), |s| format!("{s}.{}", r.table()));
            let h = l.heads.iter().find(|h| h.0 == tn);
            let &(_, t, head) = h.ok_or_else(|| Error::Invalid(format!("no head of {tn}")))?;
            let sib = ir.run.iter().any(|rn| rn != name && rn.table() == Some(tn.as_str()));
            if (l.inputs.iter().any(|i| i.table == t) || sib) && !tn.contains('@') && !tn.starts_with("fg.") {
                live.push((t, r, None));
                continue;
            }
            let hs = l.heads.iter().filter(|h| h.2.is_some()).zip(&l.lance);
            let lance = hs.into_iter().find(|(h, _)| h.0 == tn).map(|(_, x)| x.1).or(head);
            let st = &l.state;
            let ok = |f: &&File| {
                f.table_id == t
                    && head.is_none_or(|v| f.version <= v && f.retired.is_none_or(|r| r as u64 > v))
            };
            let files = st.files.iter().filter(ok).cloned().collect();
            let recipes = st.recipes.iter().filter(|rc| rc.table_id == t).cloned().collect();
            let dec =
                st.declared.iter().filter(|d| d.0 == t).map(|(_, a, b)| (a.clone(), b.clone())).collect();
            let p = provider(&n.store, t, lance, files, recipes, &dec).await?;
            let p = if tn.starts_with("fg.") { fg_store::system::full(&tn, p)? } else { p };
            ctx.register_table(r, p).map_err(df_err)?;
        }
        let row = |n: &Name| matches!(ir.graph.nodes.get(n), Some(IrNode::Rows { over: None, .. }));
        let stream = (l.options.follow || ir.run.iter().any(|r| r != name && row(r))).then(BTreeSet::new);
        let (ids, bufs, row_i) = ((table, output, l.blocks.start), BTreeMap::new(), 0);
        out.push(Box::new(SimpleViewDriver { ids, ctx, sql, live, bufs, row_i, stream }));
    }
    Ok(out)
}

struct SimpleViewDriver {
    ids: (TableId, Out, i64),
    ctx: SessionContext,
    sql: String,
    live: Vec<(TableId, TableReference, Option<Arc<Schema>>)>,
    bufs: BTreeMap<TableId, Vec<RecordBatch>>,
    row_i: i64,
    stream: Option<BTreeSet<String>>,
}

impl SimpleViewDriver {
    async fn eval(&mut self, sink: &mut Sink, is_final: bool) -> Result<()> {
        let drain = is_final || self.live.len() == 1;
        for (t, r, empty) in &mut self.live {
            let raw = if drain { self.bufs.remove(t) } else { self.bufs.get(t).cloned() }.unwrap_or_default();
            let (schema, parts) = merge_batches(raw, empty)?;
            *empty = Some(schema.clone());
            let mem = Arc::new(MemTable::try_new(schema, vec![parts]).map_err(df_err)?);
            let _ = self.ctx.deregister_table(r.clone());
            self.ctx.register_table(r.clone(), mem).map_err(df_err)?;
        }
        let need_empty = is_final && self.stream.as_ref().is_none_or(BTreeSet::is_empty);
        let bs = match self.ctx.sql(&self.sql).await {
            Ok(f) => {
                let s = Arc::new(f.schema().as_arrow().clone());
                let mut v: Vec<_> =
                    f.collect().await.map_err(df_err)?.into_iter().filter(|b| b.num_rows() > 0).collect();
                if v.is_empty() && need_empty {
                    v.push(RecordBatch::new_empty(s));
                }
                v
            }
            Err(e) if e.to_string().contains("__fg_type") || self.sql.contains("__fg_type") => {
                need_empty.then(|| RecordBatch::new_empty(sys_schema())).into_iter().collect()
            }
            Err(e) => return Err(df_err(e)),
        };
        let mut max_pos: Option<Pos> = None;
        for b in bs {
            let out = ensure_sys_cols(&b, self.ids.2, &mut self.row_i)?;
            let out = if let Some(seen) = &mut self.stream { dedup_emitted(&out, seen)? } else { out };
            if out.num_rows() > 0 || is_final {
                if let Some(p) = (out.num_rows() > 0).then(|| out.column_by_name("_pos")).flatten() {
                    max_pos = max_pos.max(Pos::from_arrow(p.as_list::<i32>())?.into_iter().max());
                }
                let file = sink.rows(&out).await?;
                sink.downstream(Msg::Rows { batch: crate::sink::addressed((file, 0), &out)?, file }).await;
            }
        }
        if let Some(p) = max_pos.filter(|_| self.stream.is_some() && !is_final) {
            sink.downstream(Msg::Mark(Mark::Advanced(p))).await;
        }
        Ok(())
    }
}

impl Driver for SimpleViewDriver {
    fn inputs(&self) -> Vec<InputSpec> {
        self.live.iter().map(|(t, _, _)| InputSpec { table: *t, ordered: true, columns: vec![] }).collect()
    }
    fn writes(&self) -> Option<TableId> {
        Some(self.ids.0)
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match ev.msg {
                Msg::Rows { batch, file } => {
                    sink.read(&[file]);
                    if batch.num_rows() > 0 {
                        self.bufs.entry(ev.table).or_default().push(batch);
                        if self.stream.is_some() {
                            self.eval(sink, false).await?;
                        }
                    } else if let Some(x) = self.live.iter_mut().find(|x| x.0 == ev.table) {
                        x.2.get_or_insert_with(|| batch.schema());
                    }
                }
                Msg::Void(rs) if !rs.is_empty() => {
                    if let Some(bs) = self.bufs.get_mut(&ev.table) {
                        if let Some((b, x)) = bs.first().zip(self.live.iter_mut().find(|x| x.0 == ev.table)) {
                            x.2.get_or_insert_with(|| b.schema());
                        }
                        let kept: Vec<_> =
                            bs.drain(..).map(|b| filter_voids(b, &rs)).collect::<Result<_>>()?;
                        *bs = kept.into_iter().filter(|b| b.num_rows() > 0).collect();
                    }
                }
                _ => {}
            }
            Ok(())
        })
    }
    fn round<'a>(&'a mut self, _sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.stream.is_none() && self.ids.1.is_some() {
                let all = vec![PosRange { lo: Pos(vec![]), hi: None }];
                void_stored(sink, self.ids.1.take(), &all, |_| true).await?;
                sink.downstream(Msg::Void(all)).await;
            }
            if self.stream.as_ref().is_none_or(BTreeSet::is_empty) {
                self.eval(sink, true).await?;
            }
            sink.downstream(Msg::Mark(Mark::End)).await;
            Ok(())
        })
    }
}

fn sys_schema() -> Arc<Schema> {
    let f = |n, t| Field::new(n, t, false);
    Arc::new(Schema::new(vec![f("_id", DataType::Utf8), f("_pos", pos_type())]))
}

fn dedup_emitted(b: &RecordBatch, seen: &mut BTreeSet<String>) -> Result<RecordBatch> {
    let Some(col) = b.column_by_name("_id") else { return Ok(b.clone()) };
    let ids = cast(col, &DataType::Utf8)?;
    let keep: Vec<_> =
        (0..b.num_rows()).map(|i| seen.insert(ids.as_string::<i32>().value(i).into())).collect();
    Ok(if keep.iter().all(|&k| k) { b.clone() } else { filter_record_batch(b, &BooleanArray::from(keep))? })
}

fn merge_batches(
    raw: Vec<RecordBatch>,
    emp: &Option<Arc<Schema>>,
) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
    let false = raw.is_empty() else { return Ok((emp.clone().unwrap_or_else(sys_schema), vec![])) };
    let ss = emp.iter().map(|s| s.as_ref().clone()).chain(raw.iter().map(|b| b.schema().as_ref().clone()));
    let m = Schema::try_merge(ss)?;
    let nul = |f: &Arc<Field>| f.is_nullable() || raw.iter().any(|b| b.column_by_name(f.name()).is_none());
    let fs: Vec<_> = m.fields().iter().map(|f| Arc::new(f.as_ref().clone().with_nullable(nul(f)))).collect();
    let schema = Arc::new(Schema::new(fs));
    let mut parts = Vec::with_capacity(raw.len());
    for b in raw {
        let col = |f: &Arc<Field>| match b.column_by_name(f.name()) {
            Some(c) => fg_store::schema::cast(f.name(), c, f.data_type()),
            None => Ok(arrow_array::new_null_array(f.data_type(), b.num_rows())),
        };
        let cs = schema.fields().iter().map(col).collect::<Result<_>>()?;
        parts.push(RecordBatch::try_new(schema.clone(), cs)?);
    }
    Ok((schema, parts))
}

fn filter_voids(b: RecordBatch, rs: &[PosRange]) -> Result<RecordBatch> {
    let Some(p) = b.column_by_name("_pos") else { return Ok(b) };
    let ps = Pos::from_arrow(p.as_list::<i32>())?;
    let k = BooleanArray::from_iter(ps.iter().map(|p| Some(!rs.iter().any(|r| r.contains(p)))));
    Ok(filter_record_batch(&b, &k)?)
}

fn ensure_sys_cols(b: &RecordBatch, block: i64, row_i: &mut i64) -> Result<RecordBatch> {
    let (n, mut fs, mut cs) = (b.num_rows(), b.schema().fields().to_vec(), b.columns().to_vec());
    if b.column_by_name("_id").is_none() {
        let ids = StringArray::from_iter_values((0..n).map(|i| format!("v_{}", *row_i + i as i64)));
        fs.push(Arc::new(Field::new("_id", DataType::Utf8, false)));
        cs.push(Arc::new(ids) as ArrayRef);
    }
    if b.column_by_name("_pos").is_none() {
        let ps: Vec<Pos> = (0..n).map(|i| Pos(vec![block, *row_i + i as i64])).collect();
        fs.push(Arc::new(Field::new("_pos", pos_type(), false)));
        cs.push(Arc::new(Pos::to_arrow(&ps)));
    }
    if b.column_by_name("__fg_h").is_none() {
        let dt = DataType::FixedSizeBinary(16);
        let hs: ArrayRef = if n == 0 {
            arrow_array::new_empty_array(&dt)
        } else {
            let k = |i| {
                let (a, b) = (block.to_le_bytes(), (*row_i + i as i64).to_le_bytes());
                fg_model::ids::Key::derive(fg_model::ids::Domain::Stamp, &[&a, &b]).0
            };
            Arc::new(arrow_array::FixedSizeBinaryArray::try_from_iter((0..n).map(k))?)
        };
        fs.push(Arc::new(Field::new("__fg_h", dt, false)));
        cs.push(hs);
    }
    *row_i += n as i64;
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fs)), cs)?)
}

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
    let env = (nd.store.clone(), l.env.clone(), op.clone(), client, rs);
    let at: Arc<Launched> = Arc::new((host.clone(), env, Default::default()));
    if !lazy && warm {
        launched(&at).await?;
    }
    let (procs, lang) = (nd.procs.clone(), op.lang.clone());
    let start: Start = Box::new(move || {
        let (procs, lang, at) = (procs.clone(), lang.clone(), at.clone());
        Box::pin(async move { procs.take_in(&lang, &launched(&at).await?).await })
    });
    let (p, g, sc) = (nd.procs.clone(), host.gate.clone(), nd.procs.shared.clone());
    let s = Slots::starting(n.max(1), usize::from(!lazy && warm), start)
        .depth(op.exec.concurrency.max(1) * 4)
        .blobs(nd.store.clone(), nd.puts.clone())
        .tmp(host.tmp.clone());
    let s = s.pooled(p).gate(g).scaled(sc, name).op(&op.name);
    if let Some(i) = crate::stamp::init(op)? {
        s.instance(i.instance, i);
    }
    Ok(s)
}

type EnvArgs = (fg_store::objstore::Store, Env, OpSpec, String, Vec<(String, String)>);
type Launched = (Arc<Host>, EnvArgs, tokio::sync::OnceCell<(Launch, Vec<Held>)>);

async fn launched((host, (store, env, op, client, ranks), once): &Launched) -> Result<Launch> {
    let f = || async {
        let (mut l, held) = host.launch(store, env, op, client).await?;
        l.vars.extend(ranks.iter().cloned());
        Ok::<_, Error>((l, held))
    };
    Ok(once.get_or_try_init(f).await?.0.clone())
}

async fn refusing(why: String) -> Result<Slots<'static>> {
    let (slot, worker) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await?;
    tokio::spawn(async move {
        while let Some(call) = worker.accept().await {
            let message = why.clone();
            tokio::spawn(async move {
                drop(call.recv().await);
                let e = Msg::Error { type_name: "PermissionDenied".into(), message, traceback: "".into() };
                drop(call.send(e).await);
            });
        }
    });
    Ok(Slots::over(vec![slot]))
}

pub(crate) fn ranks(region: &fg_model::wire::Region) -> Vec<(String, String)> {
    let (Some((r, w)), Some(m)) = (region.rank, region.peers.first()) else { return vec![] };
    let host = |p: &String| p.rsplit_once(':').map_or(p.clone(), |(h, _)| h.to_string());
    let mine = region.peers.get(r as usize).map(host);
    let loc = region.peers[..r as usize].iter().filter(|p| Some(host(p)) == mine).count();
    let (a, p) = m.rsplit_once(':').unwrap_or((m, ""));
    let ks = ["RANK", "WORLD_SIZE", "LOCAL_RANK", "PEERS", "MASTER_ADDR", "MASTER_PORT"];
    let vs = [r.to_string(), w.to_string(), loc.to_string(), region.peers.join(","), a.into(), p.into()];
    ks.into_iter().map(str::to_owned).zip(vs).collect()
}

pub(crate) fn slice_in_range(p: &[i64], r: &PosRange) -> bool {
    p >= r.lo.0.as_slice() && r.hi.as_ref().is_none_or(|h| p < h.0.as_slice())
}

pub(crate) fn span_overlaps(f: &File, ranges: &[PosRange]) -> bool {
    let Ok((lo, hi)) = serde_json::from_str::<(Pos, Pos)>(&f.span) else { return true };
    ranges.iter().any(|r| hi >= r.lo && r.hi.as_ref().is_none_or(|h| lo < *h))
}

fn addr_pos(b: &RecordBatch) -> Result<(&[u64], &arrow_array::ListArray)> {
    let bad = || Error::Invalid("a scan without _rowaddr or _pos".into());
    let (a, p) = b.column_by_name(ADDR).zip(b.column_by_name("_pos")).ok_or_else(bad)?;
    Ok((a.as_primitive::<UInt64Type>().values(), p.as_list::<i32>()))
}

type Out = Option<(TableId, u64)>;
type Rs<'a> = &'a [PosRange];
type Hits = Result<Vec<bool>>;

pub(crate) async fn void_stored_hits(
    s: &mut Sink,
    o: Out,
    r: Rs<'_>,
    mut f: impl FnMut(u64) -> bool,
) -> Hits {
    let mut hits = vec![false; r.len()];
    let Some((t, v)) = o.filter(|_| !r.is_empty()) else { return Ok(hits) };
    if let Some((_, files)) = s.own_lance.get(&t).cloned() {
        let frags: Vec<_> = files.iter().filter(|x| span_overlaps(x, r)).map(|x| x.id).collect();
        let false = frags.is_empty() else { return Ok(hits) };
        let rdr = Arc::new(FragmentReader::open(&s.store, t, v, files, (vec![], &BTreeMap::new())).await?);
        let mut by_lo: Vec<_> = r.iter().enumerate().collect();
        by_lo.sort_by(|a, b| a.1.lo.cmp(&b.1.lo));
        let disj = by_lo.windows(2).all(|w| w[0].1.hi.as_ref().is_some_and(|h| h <= &w[1].1.lo));
        let cols: BTreeSet<String> = ["_pos".into()].into();
        let futs = frags.into_iter().map(|fid| {
            let (rdr, cols, by_lo) = (rdr.clone(), cols.clone(), &by_lo);
            async move {
                let (mut rows, mut found) = (rdr.read(fid, Some(&cols)).await?, vec![]);
                while let Some(b) = rows.next().await {
                    let b = b?;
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
                fs.into_iter().filter_map(|(a, i)| (hits[i] = true, f(a).then_some(a as u32)).1).collect();
            let false = o.is_empty() else { continue };
            s.void(fid, o);
        }
        return Ok(hits);
    }
    for (idx, range) in r.iter().enumerate() {
        let mut rows = scan_after(&s.store, t, v, Some(&range.lo), &[ADDR, "_pos"]).await?;
        let mut gone: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
        'scan: while let Some(b) = rows.next().await {
            let b = b?;
            let (addrs, list) = addr_pos(&b)?;
            for (&a, p) in addrs.iter().zip(Pos::from_arrow(list)?) {
                let true = range.contains(&p) else { break 'scan };
                hits[idx] = true;
                let true = f(a) else { continue };
                gone.entry(FileId(a >> 32)).or_default().push(a as u32);
            }
        }
        gone.into_iter().for_each(|(fid, o)| s.void(fid, o));
    }
    Ok(hits)
}

pub(crate) async fn void_stored(s: &mut Sink, o: Out, r: Rs<'_>, f: impl FnMut(u64) -> bool) -> Result<()> {
    void_stored_hits(s, o, r, f).await.map(drop)
}
