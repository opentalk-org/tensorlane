//! Incremental `RowView` and `EquiJoin` drivers backed by `lease.state.view_since`.
use crate::lazy_bucket::MemStream;
use crate::zset::{has_agg_or_window, parse_equi_join, selects_id};
use crate::{
    drivers::{ensure_sys_cols, filter_voids, merged_schema, span_overlaps},
    engine::{Driver, Event, InputSpec, Lease, Node, Sink},
    scan::FragmentReader,
};
use arrow_array::{Array, RecordBatch, cast::AsArray};
use df::catalog::streaming::StreamingTable;
use df::common::TableReference;
use df::physical_plan::streaming::PartitionStream;
use df::sql::parser::Statement as DfStmt;
use df::sql::sqlparser::ast::{GroupByExpr, SelectItem, SetExpr, Statement};
use fg_model::{
    Error, Result,
    edge::{IndexValue, group_path},
    formats::{Payload, Row},
    ids::{FileId, Key, PosRange, TableId},
    record::{File, Recipe},
    wire::{Mark, Msg},
};
use fg_store::objstore::Store;
use futures::{TryStreamExt, future::BoxFuture};
use lance::deps::datafusion as df;
use object_store::path::Path as ObjPath;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
enum Mode {
    Row { inp: TableId, tref: TableReference },
    Join { left: TableId, ltref: TableReference, right: TableId, rtref: TableReference, fk: String },
}

type TableMeta = (u64, u64, u64, Vec<File>, Vec<Recipe>);
pub(crate) struct IncViewDriver {
    store: Store,
    table: TableId,
    output: (TableId, u64),
    block: i64,
    row_i: i64,
    ctx: df::prelude::SessionContext,
    sql: String,
    mode: Mode,
    live_inputs: BTreeSet<TableId>,
    skips_by: BTreeMap<TableId, BTreeSet<FileId>>,
    files_by: BTreeMap<TableId, TableMeta>,
    keeps: BTreeMap<Key, Vec<Key>>,
    live_rows: BTreeMap<TableId, Vec<RecordBatch>>,
    voids: BTreeMap<TableId, Vec<PosRange>>,
}

pub(crate) fn try_build(
    (n, l): (&Node, &Lease),
    (ctx, stmt, sql): (&df::prelude::SessionContext, &DfStmt, &str),
    refs: &[(TableId, TableReference, bool)],
    (table, output): (TableId, Option<(TableId, u64)>),
) -> Option<Box<dyn Driver>> {
    let output = output?;
    if l.options.follow || l.options.limit.is_some() || l.state.view_since.is_empty() {
        return None;
    }
    let DfStmt::Statement(s) = stmt else { return None };
    let Statement::Query(q) = s.as_ref() else { return None };
    if q.with.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else { return None };
    if sel.distinct.is_some()
        || sel.having.is_some()
        || sel.qualify.is_some()
        || !selects_id(sel, refs.len() == 1)
    {
        return None;
    }
    if !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty()) {
        return None;
    }
    if sel.projection.iter().any(|p| matches!(p, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } if has_agg_or_window(e))) {
        return None;
    }
    let since_of = |tid: TableId| l.state.view_since.iter().find(|v| v.0 == tid).map(|v| (v.1, v.2));
    let mode = if refs.len() == 1 && sel.from.len() == 1 && sel.from[0].joins.is_empty() {
        let (inp, tref, _) = &refs[0];
        since_of(*inp)?;
        Mode::Row { inp: *inp, tref: tref.clone() }
    } else if refs.len() == 2 {
        let (lt_name, rt_name, fk) = parse_equi_join(sel)?;
        let find = |nm: &str| {
            let tid = l.heads.iter().find(|h| h.0 == nm).map(|h| h.1)?;
            refs.iter().find(|(t, _, _)| *t == tid).map(|(t, r, _)| (*t, r.clone()))
        };
        let ((left, ltref), (right, rtref)) = (find(&lt_name)?, find(&rt_name)?);
        since_of(left)?;
        since_of(right)?;
        Mode::Join { left, ltref, right, rtref, fk }
    } else {
        return None;
    };
    let (mut live_inputs, mut skips_by, mut files_by) = (BTreeSet::new(), BTreeMap::new(), BTreeMap::new());
    for &(tid, _, is_live) in refs {
        let (since_v, since_lance) = since_of(tid)?;
        let head_lance = l.lance.iter().find(|x| x.0 == tid).map_or(since_lance, |x| x.1);
        let fs: Vec<File> =
            l.state.files.iter().filter(|f| f.table_id == tid && f.retired.is_none()).cloned().collect();
        let rs: Vec<Recipe> = l.state.recipes.iter().filter(|r| r.table_id == tid).cloned().collect();
        if is_live {
            live_inputs.insert(tid);
            skips_by.insert(tid, fs.iter().filter(|f| f.id == f.fragment).map(|f| f.id).collect());
        }
        files_by.insert(tid, (since_v, since_lance, head_lance, fs, rs));
    }
    let keeps: BTreeMap<Key, Vec<Key>> = l.state.keeps.iter().cloned().collect();
    Some(Box::new(IncViewDriver {
        store: n.store.clone(),
        table,
        output,
        block: l.blocks.start,
        row_i: 0,
        ctx: ctx.clone(),
        sql: sql.to_owned(),
        mode,
        live_inputs,
        skips_by,
        files_by,
        keeps,
        live_rows: BTreeMap::new(),
        voids: BTreeMap::new(),
    }))
}

impl IncViewDriver {
    fn df_err(e: impl std::fmt::Display) -> Error {
        Error::Invalid(e.to_string())
    }
    fn reg_batches(&self, tref: &TableReference, bs: Vec<RecordBatch>) -> Result<()> {
        let sc = merged_schema(&None, &[], &bs)?;
        let st: Arc<dyn PartitionStream> = Arc::new(MemStream(sc.clone(), bs));
        let tbl = Arc::new(StreamingTable::try_new(sc, vec![st]).map_err(Self::df_err)?);
        drop(self.ctx.deregister_table(tref.clone()));
        self.ctx.register_table(tref.clone(), tbl).map_err(Self::df_err)?;
        Ok(())
    }
    async fn delta_for(&mut self, tid: TableId) -> Result<Vec<RecordBatch>> {
        let mut bs = self.live_rows.remove(&tid).unwrap_or_default();
        if self.live_inputs.contains(&tid) {
            return Ok(bs);
        }
        let Some(&(since_v, _, head_lance, ref files, ref recipes)) = self.files_by.get(&tid) else {
            return Ok(bs);
        };
        let new_frags: Vec<_> = files
            .iter()
            .filter(|f| f.id == f.fragment && f.retired.is_none() && f.version > since_v)
            .map(|f| f.id)
            .collect();
        if new_frags.is_empty() {
            return Ok(bs);
        }
        let rdr =
            FragmentReader::open(&self.store, tid, head_lance, files.clone(), (recipes.clone(), &self.keeps))
                .await?;
        for fid in new_frags {
            let mut st = rdr.read(fid, None).await?;
            while let Some(b) = st.try_next().await? {
                if b.num_rows() > 0 {
                    bs.push(b);
                }
            }
        }
        Ok(bs)
    }

    async fn probe_ids(
        &self,
        tid: TableId,
        lance: u64,
        files: &[File],
        ids: &BTreeSet<String>,
    ) -> Result<BTreeMap<FileId, Vec<u32>>> {
        let mut by_file: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
        let active: Vec<&File> = files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).collect();
        let indexed: Vec<_> = active
            .iter()
            .filter(|f| f.tail_end > f.tail_start)
            .map(|f| {
                (f.id, ObjPath::from(group_path(crate::storage::file_group_key(f))), f.tail_start..f.tail_end)
            })
            .collect();
        if !indexed.is_empty() {
            let slices: Vec<_> = indexed.iter().map(|(_, p, r)| (p, r.clone())).collect();
            let keys: Vec<Key> = ids.iter().map(|id| fg_store::index::id_key(id)).collect();
            let raw = fg_store::lancefile::probe_lsm_slices_indexed(&self.store, &slices, &keys).await?;
            for (ri, v) in raw.into_iter().flatten() {
                if let IndexValue::Inline(b) = v
                    && b.len() == Row::WIDTH
                {
                    let r = Row::get(&b);
                    by_file
                        .entry(if r.file == FileId(0) { indexed[ri].0 } else { r.file })
                        .or_default()
                        .push(r.row);
                }
            }
            for (&fid, offs) in &mut by_file {
                let dels = crate::scan::log::fragment_deletes(&self.store, tid, lance, fid).await?;
                if !dels.is_empty() {
                    offs.retain(|o| dels.binary_search(o).is_err());
                }
            }
            by_file.retain(|_, v| !v.is_empty());
        }
        let unindexed: Vec<FileId> =
            active.iter().filter(|f| f.tail_end <= f.tail_start).map(|f| f.id).collect();
        if !unindexed.is_empty() {
            let rdr =
                FragmentReader::open(&self.store, tid, lance, files.to_vec(), (vec![], &self.keeps)).await?;
            let id_col: BTreeSet<String> = ["_id".into()].into();
            for fid in unindexed {
                let mut st = rdr.read(fid, Some(&id_col)).await?;
                let mut base = 0u32;
                while let Some(b) = st.try_next().await? {
                    let addrs = b
                        .column_by_name("_rowaddr")
                        .and_then(|c| c.as_primitive_opt::<arrow_array::types::UInt64Type>());
                    if let Some(col) = b.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()) {
                        for i in 0..col.len() {
                            if !col.is_null(i) && ids.contains(col.value(i)) {
                                let off = addrs.map_or(base + i as u32, |a| a.value(i) as u32);
                                by_file.entry(fid).or_default().push(off);
                            }
                        }
                    }
                    base += b.num_rows() as u32;
                }
            }
        }
        Ok(by_file)
    }

    async fn fetch_by_ids(
        &self,
        tid: TableId,
        ids: &BTreeSet<String>,
        cols: Option<&BTreeSet<String>>,
    ) -> Result<Vec<RecordBatch>> {
        let Some(&(_, _, head_lance, ref files, ref recipes)) =
            (!ids.is_empty()).then(|| self.files_by.get(&tid)).flatten()
        else {
            return Ok(vec![]);
        };
        let by_file = self.probe_ids(tid, head_lance, files, ids).await?;
        if by_file.is_empty() {
            return Ok(vec![]);
        }
        let rdr =
            FragmentReader::open(&self.store, tid, head_lance, files.clone(), (recipes.clone(), &self.keeps))
                .await?;
        let mut out = Vec::new();
        for (fid, mut offs) in by_file {
            offs.sort_unstable();
            offs.dedup();
            out.extend(rdr.take_fragment(fid, &offs, cols).await?);
        }
        Ok(out)
    }

    async fn collect_deleted_ids(&self, inp: TableId) -> Result<BTreeSet<String>> {
        let Some(&(_, since_lance, head_lance, ref files, ref recipes)) = self.files_by.get(&inp) else {
            return Ok(BTreeSet::new());
        };
        let mut gone_ids = BTreeSet::new();
        if let Some(vs) = self.voids.get(&inp).filter(|v| !v.is_empty()) {
            let hits: Vec<FileId> =
                files.iter().filter(|f| f.id == f.fragment && span_overlaps(f, vs)).map(|f| f.id).collect();
            if !hits.is_empty() {
                let rdr = FragmentReader::open(
                    &self.store,
                    inp,
                    head_lance,
                    files.clone(),
                    (recipes.clone(), &self.keeps),
                )
                .await?;
                let cols: BTreeSet<String> = ["_id".into(), "_pos".into()].into();
                for fid in hits {
                    let mut st = rdr.read(fid, Some(&cols)).await?;
                    while let Some(b) = st.try_next().await? {
                        let ps = crate::chain::positions(&b)?;
                        if let Some(ids) = b.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()) {
                            for (i, p) in ps.iter().enumerate() {
                                if vs.iter().any(|vr| vr.contains(p)) && !ids.is_null(i) {
                                    gone_ids.insert(ids.value(i).to_owned());
                                }
                            }
                        }
                    }
                }
            }
        }
        if head_lance > since_lance {
            let diff = crate::scan::log::version_diff(&self.store, inp, since_lance, head_lance).await?;
            let mut by_f: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
            for (addr, _) in diff.deleted {
                by_f.entry(addr.file()).or_default().push(u64::from(addr) as u32);
            }
            if !by_f.is_empty() {
                let rdr = FragmentReader::open(
                    &self.store,
                    inp,
                    since_lance,
                    files.clone(),
                    (recipes.clone(), &self.keeps),
                )
                .await?;
                let cols: BTreeSet<String> = ["_id".into()].into();
                for (fid, offs) in by_f {
                    for b in rdr.take_fragment(fid, &offs, Some(&cols)).await? {
                        if let Some(ids) = b.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()) {
                            for i in 0..ids.len() {
                                if !ids.is_null(i) {
                                    gone_ids.insert(ids.value(i).to_owned());
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(gone_ids)
    }

    async fn void_own_ids(
        &self,
        sink: &mut Sink,
        gone: &BTreeSet<String>,
        emitted: &BTreeSet<String>,
    ) -> Result<()> {
        let to_void: BTreeSet<String> = gone.difference(emitted).cloned().collect();
        if let Some((hl, own_files)) =
            (!to_void.is_empty()).then(|| sink.own_lance.get(&self.output.0).cloned()).flatten()
        {
            for (fid, offs) in self.probe_ids(self.output.0, hl, &own_files, &to_void).await? {
                sink.void(fid, offs);
            }
        }
        Ok(())
    }

    async fn left_ids_for_fk(
        &self,
        left: TableId,
        fk: &str,
        fk_vals: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>> {
        let mut out = BTreeSet::new();
        let Some(&(_, _, hl, ref lf, ref lr)) =
            (!fk_vals.is_empty()).then(|| self.files_by.get(&left)).flatten()
        else {
            return Ok(out);
        };
        let rdr = FragmentReader::open(&self.store, left, hl, lf.clone(), (lr.clone(), &self.keeps)).await?;
        let cols: BTreeSet<String> = ["_id".into(), fk.into()].into();
        for f in lf.iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
            let mut st = rdr.read(f.id, Some(&cols)).await?;
            while let Some(b) = st.try_next().await? {
                if let (Some(id_c), Some(fk_c)) = (
                    b.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()),
                    b.column_by_name(fk).and_then(|c| c.as_string_opt::<i32>()),
                ) {
                    for i in 0..b.num_rows() {
                        if !id_c.is_null(i) && !fk_c.is_null(i) && fk_vals.contains(fk_c.value(i)) {
                            out.insert(id_c.value(i).to_owned());
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

impl Driver for IncViewDriver {
    fn inputs(&self) -> Vec<InputSpec> {
        self.live_inputs.iter().map(|&table| InputSpec { table, ordered: true, columns: vec![] }).collect()
    }
    fn writes(&self) -> Option<TableId> {
        Some(self.table)
    }
    fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        self.skips_by.get(&table).cloned().unwrap_or_default()
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match ev.msg {
                Msg::Rows { batch, file } => {
                    sink.read(&[file]);
                    if batch.num_rows() > 0 {
                        self.live_rows.entry(ev.table).or_default().push(batch);
                    }
                }
                Msg::Void(rs) if !rs.is_empty() => {
                    if let Some(bs) = self.live_rows.get_mut(&ev.table) {
                        *bs = bs
                            .drain(..)
                            .map(|b| filter_voids(b, &rs))
                            .collect::<Result<Vec<_>>>()?
                            .into_iter()
                            .filter(|b| b.num_rows() > 0)
                            .collect();
                    }
                    self.voids.entry(ev.table).or_default().extend(rs);
                }
                _ => {}
            }
            Ok(())
        })
    }
    fn round<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut emitted_ids = BTreeSet::new();
            let (has_work, void_inp) = match self.mode {
                Mode::Row { inp, ref tref } => {
                    let tref = tref.clone();
                    let bs = self.delta_for(inp).await?;
                    let has = !bs.is_empty();
                    if has {
                        self.reg_batches(&tref, bs)?;
                    }
                    (has, inp)
                }
                Mode::Join { left, ref ltref, right, ref rtref, ref fk } => {
                    let (ltref, rtref, fk) = (ltref.clone(), rtref.clone(), fk.clone());
                    let (mut l_bs, r_live) = (self.delta_for(left).await?, self.delta_for(right).await?);
                    let col_strs = |bs: &[RecordBatch], name: &str| -> BTreeSet<String> {
                        bs.iter()
                            .filter_map(|b| b.column_by_name(name)?.as_string_opt::<i32>())
                            .flat_map(|c| {
                                (0..c.len()).filter(|&i| !c.is_null(i)).map(|i| c.value(i).to_owned())
                            })
                            .collect()
                    };
                    // Pull left rows matching right-side deltas (when right updated/inserted without left delta).
                    let r_delta_ids = col_strs(&r_live, "_id");
                    if !r_delta_ids.is_empty() {
                        let have_l = col_strs(&l_bs, "_id");
                        if fk == "_id" {
                            let need_l: BTreeSet<String> = r_delta_ids.difference(&have_l).cloned().collect();
                            l_bs.extend(self.fetch_by_ids(left, &need_l, None).await?);
                        } else if let Some(&(_, _, hl, ref lf, ref lr)) = self.files_by.get(&left) {
                            let rdr = FragmentReader::open(
                                &self.store,
                                left,
                                hl,
                                lf.clone(),
                                (lr.clone(), &self.keeps),
                            )
                            .await?;
                            for f in lf.iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
                                let mut st = rdr.read(f.id, None).await?;
                                while let Some(b) = st.try_next().await? {
                                    if let Some(c) =
                                        b.column_by_name(&fk).and_then(|c| c.as_string_opt::<i32>())
                                    {
                                        let id_c =
                                            b.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>());
                                        let mask: Vec<bool> = (0..c.len())
                                            .map(|i| {
                                                !c.is_null(i)
                                                    && r_delta_ids.contains(c.value(i))
                                                    && id_c.is_none_or(|ic| {
                                                        ic.is_null(i) || !have_l.contains(ic.value(i))
                                                    })
                                            })
                                            .collect();
                                        if mask.iter().any(|&m| m) {
                                            l_bs.push(df::arrow::compute::filter_record_batch(
                                                &b,
                                                &arrow_array::BooleanArray::from(mask),
                                            )?);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    let need_r: BTreeSet<String> =
                        col_strs(&l_bs, &fk).difference(&r_delta_ids).cloned().collect();
                    let rcols = (!self.sql.contains('*')).then(|| {
                        let mut cs: BTreeSet<String> = ["_id".into(), "_pos".into()].into();
                        cs.extend(
                            self.sql
                                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                                .filter(|t| !t.is_empty())
                                .map(str::to_owned),
                        );
                        cs
                    });
                    let mut r_bs = self.fetch_by_ids(right, &need_r, rcols.as_ref()).await?;
                    r_bs.extend(r_live);
                    let has = !l_bs.is_empty() && !r_bs.is_empty();
                    if has {
                        self.reg_batches(&ltref, l_bs)?;
                        self.reg_batches(&rtref, r_bs)?;
                    }
                    (has, left)
                }
            };
            if has_work {
                let df = self.ctx.sql(&self.sql).await.map_err(Self::df_err)?;
                let (mut rows, own) = (
                    df.execute_stream().await.map_err(Self::df_err)?,
                    sink.own_lance.get(&self.output.0).cloned(),
                );
                while let Some(b) = rows.try_next().await.map_err(|e| Error::Invalid(e.to_string()))? {
                    if b.num_rows() == 0 {
                        continue;
                    }
                    let mut b = ensure_sys_cols(&b, self.block, &mut self.row_i)?;
                    let ids: BTreeSet<String> = b
                        .column_by_name("_id")
                        .and_then(|c| c.as_string_opt::<i32>())
                        .map(|c| {
                            (0..c.len()).filter(|&i| !c.is_null(i)).map(|i| c.value(i).to_owned()).collect()
                        })
                        .unwrap_or_default();
                    if let Some((hl, ref own_files)) = own
                        && !ids.is_empty()
                    {
                        let by = self.probe_ids(self.output.0, hl, own_files, &ids).await?;
                        if !by.is_empty() {
                            b = crate::feed::merge::replace_emitted(
                                (&self.store, self.output.0, hl, own_files),
                                &by,
                                &self.keeps,
                                b,
                                sink,
                            )
                            .await?;
                        }
                    }
                    emitted_ids.extend(ids);
                    let file = sink.rows(&b).await?;
                    sink.downstream(Msg::Rows { batch: crate::sink::addressed((file, 0), &b)?, file }).await;
                }
            }
            let mut gone = self.collect_deleted_ids(void_inp).await?;
            if let Mode::Join { left, right, ref fk, .. } = self.mode {
                let r_gone = self.collect_deleted_ids(right).await?;
                if !r_gone.is_empty() {
                    if fk == "_id" {
                        gone.extend(r_gone);
                    } else {
                        gone.extend(self.left_ids_for_fk(left, fk, &r_gone).await?);
                    }
                }
            }
            self.void_own_ids(sink, &gone, &emitted_ids).await?;
            sink.emit_voids().await?;
            (sink.downstream(Msg::Mark(Mark::End)).await, Ok(())).1
        })
    }
}
