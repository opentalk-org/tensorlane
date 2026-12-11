//! Tier-1 zero-copy SQL view driver: `WHERE` bitmask/offset forwarding (>= 5% selectivity)
//! and zero-copy `UNION ALL` over static base-only source fragments.

use crate::drivers::{ensure_sys_cols, void_stored};
use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::{lazy_bucket::MemStream, scan::FragmentReader};
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, cast::AsArray, types::UInt64Type};
use arrow_schema::{DataType, Schema, SchemaRef};
use df::sql::sqlparser::ast::{
    Expr as SqlExpr, GroupByExpr, Select, SelectItem, SetExpr, SetOperator, SetQuantifier, Statement,
    TableFactor,
};
use df::{
    catalog::streaming::StreamingTable, common::TableReference, physical_plan::streaming::PartitionStream,
    sql::parser::Statement as DfStmt,
};
use fg_model::ids::{Key, Pos, PosRange, TableId};
use fg_model::{Error, Result, part::SourceRef, record::File, wire::Msg};
use fg_store::objstore::Store;
use futures::{TryStreamExt, future::BoxFuture};
use lance::deps::datafusion as df;
use std::{collections::BTreeMap, sync::Arc};

type UnionBranch = (TableId, String, u64, Vec<String>, Vec<File>);
type FilterPlan = (TableId, String, u64, TableReference, String, Vec<String>, Vec<File>);

enum Tier1Kind {
    Filter(Box<FilterPlan>),
    UnionAll(Vec<UnionBranch>),
}

pub(crate) struct Tier1ViewDriver {
    store: Store,
    table: TableId,
    output: Option<(TableId, u64)>,
    block: i64,
    row_i: i64,
    ctx: df::prelude::SessionContext,
    kind: Tier1Kind,
}

fn df_err(e: impl std::fmt::Display) -> Error {
    Error::Failed(format!("tier1 sql: {e}"))
}

fn simple_proj(sel: &Select) -> Option<Vec<String>> {
    if sel.distinct.is_some()
        || sel.having.is_some()
        || sel.qualify.is_some()
        || !matches!(&sel.group_by, GroupByExpr::Expressions(e, _) if e.is_empty())
        || sel.from.len() != 1
        || !sel.from[0].joins.is_empty()
    {
        return None;
    }
    let mut cols = Vec::new();
    for item in &sel.projection {
        match item {
            SelectItem::UnnamedExpr(SqlExpr::Identifier(id)) => cols.push(id.value.clone()),
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) if parts.len() == 2 => {
                cols.push(parts[1].value.clone());
            }
            _ => return None,
        }
    }
    if cols.is_empty() || !cols.iter().any(|c| c == "_id") || cols.iter().any(|c| c == "_rowaddr") {
        return None;
    }
    Some(cols)
}

fn from_table_name(sel: &Select) -> Option<String> {
    let TableFactor::Table { name, .. } = &sel.from.first()?.relation else { return None };
    Some(name.0.iter().map(|i| i.to_string().trim_matches('"').to_owned()).collect::<Vec<_>>().join("."))
}

fn collect_union_branches<'a>(expr: &'a SetExpr, out: &mut Vec<&'a Select>) -> bool {
    match expr {
        SetExpr::Select(sel) if sel.selection.is_none() => {
            out.push(sel);
            true
        }
        SetExpr::SetOperation { op: SetOperator::Union, set_quantifier: SetQuantifier::All, left, right } => {
            collect_union_branches(left, out) && collect_union_branches(right, out)
        }
        _ => false,
    }
}

fn static_base_files(l: &Lease, t: TableId, head: Option<u64>) -> Option<Vec<File>> {
    if l.state.recipes.iter().any(|r| r.table_id == t) || l.state.declared.iter().any(|d| d.0 == t) {
        return None;
    }
    let lv = |f: &File| head.is_none_or(|v| f.version <= v && f.retired.is_none_or(|r| r as u64 > v));
    let all: Vec<File> = l.state.files.iter().filter(|f| f.table_id == t && lv(f)).cloned().collect();
    if all.iter().any(|f| f.id != f.fragment) {
        return None;
    }
    let base: Vec<File> = all.into_iter().filter(|f| f.id == f.fragment).collect();
    (!base.is_empty()).then_some(base)
}

fn file_col_types(files: &[File], cols: &[String]) -> Option<Vec<DataType>> {
    let f = files.first()?;
    let sc = if let Some(m) = fg_store::ext_parquet::parse_ext(f) {
        fg_store::ext_parquet::table_schema(&m).ok()?.as_ref().clone()
    } else {
        serde_json::from_str::<Schema>(f.value_type.as_deref()?).ok()?
    };
    cols.iter().map(|c| sc.field_with_name(c).ok().map(|f| f.data_type().clone())).collect()
}

fn plain_source_virtual(sf: &File) -> bool {
    sf.source_ref().is_none_or(|s| {
        s.keep_offsets.is_none()
            && s.steps.is_empty()
            && s.view_pos_prefix.is_none()
            && s.proj_cols.is_empty()
    })
}

fn make_source_ref(
    src_table: TableId,
    src_name: &str,
    sf: &File,
    keep_offsets: Option<Vec<u32>>,
    proj_cols: Vec<String>,
    view_pos_prefix: Option<i64>,
) -> SourceRef {
    let ext = fg_store::ext_parquet::parse_ext(sf);
    let gh = ext
        .as_ref()
        .and_then(|m| m.group_hash.parse::<Key>().ok())
        .or_else(|| sf.source_ref().filter(|s| s.virtual_copy).map(|s| s.source_group))
        .or_else(|| sf.group_hash())
        .unwrap_or_else(|| crate::storage::group_key(src_table, sf.id));
    let (ext_parquet_json, ext_parquet_fid) = match ext {
        Some(m) => (serde_json::to_string(&m).ok(), Some(sf.id)),
        None => (None, None),
    };
    SourceRef {
        source_table: src_table,
        source_file: sf.id,
        source_group: gh,
        source_version: 0,
        rank: 0,
        source_name: src_name.to_owned(),
        virtual_copy: true,
        steps: vec![],
        ext_parquet_json,
        ext_parquet_fid,
        keep_offsets,
        proj_cols,
        view_pos_prefix,
    }
}

pub(crate) fn try_build(
    (n, l): (&Node, &Lease),
    (ctx, stmt, _sql): (&df::prelude::SessionContext, &DfStmt, &str),
    refs: &[(TableId, TableReference, bool, String, Option<u64>)],
    (table, output): (TableId, Option<(TableId, u64)>),
) -> Option<Box<dyn Driver>> {
    if l.options.follow
        || l.options.limit.is_some()
        || refs.is_empty()
        || refs.iter().any(|r| r.2 || r.3.starts_with("fg."))
    {
        return None;
    }
    let DfStmt::Statement(s) = stmt else { return None };
    let Statement::Query(q) = s.as_ref() else { return None };
    if q.with.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let lance_of =
        |t: TableId, head: Option<u64>| l.lance.iter().find(|x| x.0 == t).map(|x| x.1).or(head).unwrap_or(0);
    let kind = match q.body.as_ref() {
        SetExpr::Select(sel) if sel.selection.is_some() && refs.len() == 1 => {
            let proj_cols = simple_proj(sel)?;
            let (t, tref, _, tn, head) = &refs[0];
            let files = static_base_files(l, *t, *head)?;
            let _ = file_col_types(&files, &proj_cols)?;
            let mut q2 = q.clone();
            if let SetExpr::Select(s2) = q2.body.as_mut() {
                let ident =
                    |n| SelectItem::UnnamedExpr(SqlExpr::Identifier(df::sql::sqlparser::ast::Ident::new(n)));
                s2.projection.insert(0, ident("_rowaddr"));
                if !proj_cols.iter().any(|c| c == "_pos") {
                    s2.projection.push(ident("_pos"));
                }
            }
            Tier1Kind::Filter(Box::new((
                *t,
                tn.clone(),
                lance_of(*t, *head),
                tref.clone(),
                q2.to_string(),
                proj_cols,
                files,
            )))
        }
        SetExpr::SetOperation { .. } => {
            let mut sels = Vec::new();
            if !collect_union_branches(q.body.as_ref(), &mut sels) || sels.len() < 2 {
                return None;
            }
            let mut branches = Vec::with_capacity(sels.len());
            let (mut exp_cols, mut exp_types): (Option<Vec<String>>, Option<Vec<DataType>>) = (None, None);
            for sel in sels {
                let cols = simple_proj(sel)?;
                if exp_cols.as_ref().is_some_and(|e| e != &cols) {
                    return None;
                }
                let tname = from_table_name(sel)?;
                let (t, _, _, tn, head) = refs.iter().find(|r| r.3 == tname)?;
                let files = static_base_files(l, *t, *head)?;
                let types = file_col_types(&files, &cols)?;
                if exp_types.as_ref().is_some_and(|e| e != &types) {
                    return None;
                }
                exp_cols.get_or_insert_with(|| cols.clone());
                exp_types.get_or_insert(types);
                branches.push((*t, tn.clone(), lance_of(*t, *head), cols, files));
            }
            Tier1Kind::UnionAll(branches)
        }
        _ => return None,
    };
    Some(Box::new(Tier1ViewDriver {
        store: n.store.clone(),
        table,
        output,
        block: l.blocks.start,
        row_i: 0,
        ctx: ctx.clone(),
        kind,
    }))
}

fn project_with_pos(b: &RecordBatch, cols: &[String]) -> Result<RecordBatch> {
    let mut idx: Vec<usize> = cols.iter().filter_map(|c| b.schema().index_of(c).ok()).collect();
    if let Ok(pi) = b.schema().index_of("_pos")
        && !idx.contains(&pi)
    {
        idx.push(pi);
    }
    Ok(b.project(&idx)?)
}

fn prefix_pos(batch: RecordBatch, pfx: i64) -> Result<RecordBatch> {
    let Ok(pi) = batch.schema().index_of("_pos") else { return Ok(batch) };
    let list = batch
        .column(pi)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| Error::Invalid("_pos is not a position list".into()))?;
    let pos: Vec<Pos> =
        Pos::from_arrow(list)?.into_iter().map(|p| Pos([&[pfx][..], &p.0].concat())).collect();
    let mut cols = batch.columns().to_vec();
    cols[pi] = Arc::new(Pos::to_arrow(&pos)) as ArrayRef;
    Ok(RecordBatch::try_new(batch.schema(), cols)?)
}

fn concat_one(mut bs: Vec<RecordBatch>) -> Result<Option<RecordBatch>> {
    match bs.len() {
        0 => Ok(None),
        1 => Ok(bs.pop()),
        _ => Ok(Some(df::arrow::compute::concat_batches(&bs[0].schema(), &bs)?)),
    }
}

async fn emit_virtual(sink: &mut Sink, batch: &RecordBatch, sr: SourceRef) -> Result<()> {
    let dst = sink.virtual_rows(batch, sr).await?;
    sink.downstream(Msg::Rows { batch: crate::sink::addressed((dst, 0), batch)?, file: dst }).await;
    Ok(())
}

impl Tier1ViewDriver {
    async fn run_all(&mut self, sink: &mut Sink) -> Result<()> {
        if self.output.is_some() {
            let all = vec![PosRange { lo: Pos(vec![]), hi: None }];
            void_stored(sink, self.output, &all, |_| true).await?;
            self.output = None;
            sink.downstream(Msg::Void(all)).await;
        }
        let (mut emitted, mut empty_sc): (bool, Option<SchemaRef>) = (false, None);
        match &self.kind {
            Tier1Kind::UnionAll(branches) => {
                for (bi, (t, tn, lance, cols, files)) in branches.iter().enumerate() {
                    let rdr = FragmentReader::open(
                        &self.store,
                        *t,
                        *lance,
                        files.clone(),
                        (vec![], &BTreeMap::new()),
                    )
                    .await?;
                    for sf in files {
                        let dels = crate::scan::log::fragment_deletes(&self.store, *t, *lance, sf.id).await?;
                        let Some(raw) = concat_one(rdr.read(sf.id, None).await?.try_collect().await?)? else {
                            continue;
                        };
                        let proj = prefix_pos(project_with_pos(&raw, cols)?, bi as i64)?;
                        empty_sc.get_or_insert_with(|| proj.schema());
                        if proj.num_rows() == 0 {
                            continue;
                        }
                        emitted = true;
                        if dels.is_empty() && plain_source_virtual(sf) {
                            emit_virtual(
                                sink,
                                &proj,
                                make_source_ref(*t, tn, sf, None, cols.clone(), Some(bi as i64)),
                            )
                            .await?;
                        } else {
                            let b = ensure_sys_cols(&proj, self.block, &mut self.row_i)?;
                            let _ = crate::ranks::emit_view_batch(sink, &b).await?;
                        }
                    }
                }
            }
            Tier1Kind::Filter(fp) => {
                let (src_table, src_name, src_lance, tref, sql_with_addr, proj_cols, files) = fp.as_ref();
                let rdr = FragmentReader::open(
                    &self.store,
                    *src_table,
                    *src_lance,
                    files.clone(),
                    (vec![], &BTreeMap::new()),
                )
                .await?;
                for sf in files {
                    let dels = crate::scan::log::fragment_deletes(&self.store, *src_table, *src_lance, sf.id)
                        .await?;
                    let Some(raw) = concat_one(rdr.read(sf.id, None).await?.try_collect().await?)? else {
                        continue;
                    };
                    if empty_sc.is_none() {
                        empty_sc = Some(project_with_pos(&raw, proj_cols)?.schema());
                    }
                    if raw.num_rows() == 0 {
                        continue;
                    }
                    let sc = raw.schema();
                    let tbl = Arc::new(
                        StreamingTable::try_new(
                            sc.clone(),
                            vec![Arc::new(MemStream(sc, vec![raw.clone()])) as Arc<dyn PartitionStream>],
                        )
                        .map_err(df_err)?,
                    );
                    drop(self.ctx.deregister_table(tref.clone()));
                    self.ctx.register_table(tref.clone(), tbl).map_err(df_err)?;
                    let out_bs: Vec<RecordBatch> =
                        self.ctx.sql(sql_with_addr).await.map_err(df_err)?.collect().await.map_err(df_err)?;
                    let keep: Vec<u32> = out_bs
                        .iter()
                        .flat_map(|ob| {
                            ob.column(0).as_primitive::<UInt64Type>().values().iter().map(|&a| a as u32)
                        })
                        .collect();
                    if keep.is_empty() {
                        continue;
                    }
                    emitted = true;
                    if dels.is_empty()
                        && plain_source_virtual(sf)
                        && keep.len() * 20 >= sf.rows.max(1) as usize
                    {
                        let take_idx = arrow_array::UInt32Array::from_iter_values(keep.iter().copied());
                        let proj = project_with_pos(
                            &df::arrow::compute::take_record_batch(&raw, &take_idx)?,
                            proj_cols,
                        )?;
                        emit_virtual(
                            sink,
                            &proj,
                            make_source_ref(*src_table, src_name, sf, Some(keep), proj_cols.clone(), None),
                        )
                        .await?;
                    } else {
                        for ob in out_bs.into_iter().filter(|b| b.num_rows() > 0) {
                            let drop_addr: Vec<usize> = (1..ob.num_columns()).collect();
                            let b = ensure_sys_cols(&ob.project(&drop_addr)?, self.block, &mut self.row_i)?;
                            let _ = crate::ranks::emit_view_batch(sink, &b).await?;
                        }
                    }
                }
            }
        }
        if !emitted && let Some(sc) = empty_sc {
            let b = ensure_sys_cols(&RecordBatch::new_empty(sc), self.block, &mut self.row_i)?;
            let file = sink.rows(&b).await?;
            sink.downstream(Msg::Rows { batch: crate::sink::addressed((file, 0), &b)?, file }).await;
        }
        Ok(())
    }
}

impl Driver for Tier1ViewDriver {
    fn inputs(&self) -> Vec<InputSpec> {
        vec![]
    }
    fn writes(&self) -> Option<TableId> {
        Some(self.table)
    }
    fn event<'a>(&'a mut self, _: Event, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn round<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.run_all(sink).await })
    }
}
