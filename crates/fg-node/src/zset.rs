//! Minimal weighted-batch helpers (`positions`, `weighted`, `consolidate`, `Source`) for `merge` & `sink`.
//! (Superseded incremental Z-set view maintenance is replaced by Value-Edge Tier 1–4 SQL in `sql.rs`.)
use arrow_array::cast::AsArray;
use arrow_array::types::Int8Type;
use arrow_array::{ArrayRef, Int8Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use fg_model::ids::Pos;
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use lance::deps::datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use std::collections::HashMap;
use std::sync::Arc;
pub(crate) const WEIGHT: &str = "__fg_weight";
pub(crate) const POS: &str = "_pos";
#[allow(dead_code)]
pub(crate) trait Source: Send + Sync {
    fn scan(&self) -> BoxFuture<'_, Result<BoxStream<'static, Result<RecordBatch>>>>;
}
pub(crate) fn df(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("view: {e}"))
}
pub(crate) fn weights(chunk: &RecordBatch) -> Result<Vec<i8>> {
    match chunk.column_by_name(WEIGHT) {
        Some(w) => {
            Ok(w.as_primitive_opt::<Int8Type>().ok_or_else(|| df("weights are int8"))?.values().to_vec())
        }
        None => Ok(vec![1; chunk.num_rows()]),
    }
}
pub(crate) fn weighted(batch: &RecordBatch, w: &[i8]) -> Result<RecordBatch> {
    let keep: Vec<usize> =
        (0..batch.num_columns()).filter(|&i| batch.schema().field(i).name() != WEIGHT).collect();
    let batch = batch.project(&keep)?;
    let (mut fields, mut cols) = (batch.schema().fields().to_vec(), batch.columns().to_vec());
    fields.push(Arc::new(Field::new(WEIGHT, DataType::Int8, false)));
    cols.push(Arc::new(Int8Array::from(w.to_vec())));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}
pub(crate) fn positions(chunk: &RecordBatch) -> Result<Vec<Pos>> {
    let pos = chunk.column_by_name(POS).ok_or_else(|| df("rows without _pos"))?;
    Pos::from_arrow(pos.as_list::<i32>())
}

pub(crate) fn consolidate(rows: &RecordBatch) -> Result<RecordBatch> {
    let schema = rows.schema();
    let columns: Vec<_> = (0..rows.num_columns()).filter(|&i| schema.field(i).name() != WEIGHT).collect();
    let data = rows.project(&columns)?;
    let fields = data.schema().fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let converted = RowConverter::new(fields)?.convert_columns(data.columns())?;
    let w = weights(rows)?;
    let (mut first, mut sums): (HashMap<OwnedRow, usize>, Vec<(u32, i64)>) = Default::default();
    for (i, row) in converted.iter().enumerate() {
        let at = *first.entry(row.owned()).or_insert_with(|| (sums.push((i as u32, 0)), sums.len() - 1).1);
        sums[at].1 += i64::from(w[i]);
    }
    sums.retain(|s| s.1 != 0);
    let kept = take_record_batch(rows, &sums.iter().map(|s| s.0).collect::<UInt32Array>())?;
    let w = sums.iter().map(|s| i8::try_from(s.1).map_err(|_| df("a row's weight passed 127")));
    let w: ArrayRef = Arc::new(Int8Array::from(w.collect::<Result<Vec<_>>>()?));
    let at = schema.index_of(WEIGHT)?;
    let columns = kept.columns().iter().enumerate().map(|(i, c)| if i == at { w.clone() } else { c.clone() });
    Ok(RecordBatch::try_new(schema, columns.collect())?)
}

pub(crate) fn ranks(region: &fg_model::wire::Region) -> Vec<(String, String)> {
    let (Some((r, w)), Some(m)) = (region.rank, region.peers.first()) else { return vec![] };
    fn host(p: &str) -> &str {
        p.rsplit_once(':').map_or(p, |(h, _)| h)
    }
    let mine = region.peers.get(r as usize).map(|p| host(p));
    let loc = region.peers[..r as usize].iter().filter(|p| Some(host(p)) == mine).count();
    let (a, p) = m.rsplit_once(':').unwrap_or((m, ""));
    let ks = ["RANK", "WORLD_SIZE", "LOCAL_RANK", "PEERS", "MASTER_ADDR", "MASTER_PORT"];
    let vs = [r.to_string(), w.to_string(), loc.to_string(), region.peers.join(","), a.into(), p.into()];
    ks.into_iter().map(str::to_owned).zip(vs).collect()
}

pub(crate) fn slice_in_range(p: &[i64], r: &fg_model::ids::PosRange) -> bool {
    p >= r.lo.0.as_slice() && r.hi.as_ref().is_none_or(|h| p < h.0.as_slice())
}

pub(crate) fn span_overlaps(f: &fg_model::record::File, ranges: &[fg_model::ids::PosRange]) -> bool {
    let Ok((lo, hi)) = serde_json::from_str::<(Pos, Pos)>(&f.span) else { return true };
    ranges.iter().any(|r| hi >= r.lo && r.hi.as_ref().is_none_or(|h| lo < *h))
}

use lance::deps::datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, JoinConstraint, JoinOperator, Select, SelectItem, TableFactor,
};

pub(crate) fn has_agg_or_window(e: &Expr) -> bool {
    const AGGS: &[&str] =
        &["count", "sum", "avg", "mean", "min", "max", "array_agg", "string_agg", "median", "stddev", "var"];
    match e {
        Expr::Function(f) => {
            f.over.is_some() || AGGS.contains(&f.name.to_string().to_ascii_lowercase().as_str())
        }
        Expr::BinaryOp { left, right, .. } => has_agg_or_window(left) || has_agg_or_window(right),
        Expr::UnaryOp { expr, .. } | Expr::Nested(expr) | Expr::Cast { expr, .. } => has_agg_or_window(expr),
        _ => false,
    }
}

pub(crate) fn selects_id(sel: &Select, allow_wildcard: bool) -> bool {
    sel.projection.iter().any(|p| match p {
        SelectItem::UnnamedExpr(Expr::Identifier(i)) => i.value == "_id",
        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(ps)) => ps.last().is_some_and(|i| i.value == "_id"),
        SelectItem::ExprWithAlias { alias, .. } => alias.value == "_id",
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => allow_wildcard,
        _ => false,
    })
}

fn table_alias(tf: &TableFactor) -> Option<(String, Option<String>)> {
    let TableFactor::Table { name, alias, .. } = tf else { return None };
    let raw = name
        .0
        .iter()
        .map(|i| i.as_ident().map_or_else(|| i.to_string(), |x| x.value.clone()))
        .collect::<Vec<_>>()
        .join(".");
    Some((raw, alias.as_ref().map(|a| a.name.value.clone())))
}

pub(crate) fn parse_equi_join(sel: &Select) -> Option<(String, String, String)> {
    let [twj] = sel.from.as_slice() else { return None };
    let [join] = twj.joins.as_slice() else { return None };
    let (JoinOperator::Inner(JoinConstraint::On(Expr::BinaryOp { left, op: BinaryOperator::Eq, right }))
    | JoinOperator::Join(JoinConstraint::On(Expr::BinaryOp { left, op: BinaryOperator::Eq, right }))) =
        &join.join_operator
    else {
        return None;
    };
    let ((lt, la), (rt, ra)) = (table_alias(&twj.relation)?, table_alias(&join.relation)?);
    let qual = |e: &Expr| match e {
        Expr::CompoundIdentifier(ps) if ps.len() == 2 => Some((ps[0].value.clone(), ps[1].value.clone())),
        _ => None,
    };
    let ((q1, c1), (q2, c2)) = (qual(left)?, qual(right)?);
    let is_l = |q: &str| la.as_deref() == Some(q) || lt == q;
    let is_r = |q: &str| ra.as_deref() == Some(q) || rt == q;
    if is_r(&q1) && c1 == "_id" && is_l(&q2) {
        Some((lt, rt, c2))
    } else if is_l(&q1) && is_r(&q2) && c2 == "_id" {
        Some((lt, rt, c1))
    } else {
        None
    }
}

pub(crate) fn retain_live_covered(
    covered: &mut std::collections::BTreeMap<fg_model::ids::FileId, (u64, u64, bool)>,
    lease: &fg_model::lease::Lease,
    over: fg_model::ids::TableId,
    reads: &std::collections::BTreeSet<String>,
) {
    for col in crate::stages::transitive_cols(over, reads, &lease.state.recipes) {
        if let Some(rec) =
            lease.state.recipes.iter().rev().find(|r| r.table_id == over && r.column_name == col)
        {
            covered.retain(|f, _| {
                lease.state.coverage.iter().any(|c| {
                    c.table_id == over && c.column_name == col && c.op_key == rec.op_key && c.fragment == *f
                })
            });
        }
    }
}

use lance::deps::datafusion as dfn;

pub fn warm_ctx() {
    fg_store::sql::warm_ctx();
    let _ = (view_base(false), view_base(true));
}
fn view_base(parallel: bool) -> &'static dfn::execution::SessionState {
    static SEQ: std::sync::OnceLock<dfn::execution::SessionState> = std::sync::OnceLock::new();
    static PAR: std::sync::OnceLock<dfn::execution::SessionState> = std::sync::OnceLock::new();
    (if parallel { &PAR } else { &SEQ }).get_or_init(|| {
        let p = if parallel {
            std::thread::available_parallelism().map_or(4, |n| n.get()).clamp(2, 8)
        } else {
            1
        };
        let cfg = dfn::prelude::SessionConfig::new()
            .with_target_partitions(p)
            .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false)
            .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
        dfn::execution::SessionStateBuilder::new_from_existing(fg_store::sql::base_state())
            .with_config(cfg)
            .build()
    })
}

pub(crate) fn view_ctx(parallel: bool) -> Result<dfn::prelude::SessionContext> {
    use dfn::catalog::{
        CatalogProvider, CatalogProviderList, MemoryCatalogProvider as Mc, MemoryCatalogProviderList as Mcl,
        MemorySchemaProvider as Ms,
    };
    let (cat, list) = (Arc::new(Mc::new()), Arc::new(Mcl::new()));
    cat.register_schema("public", Arc::new(Ms::new())).map_err(df)?;
    cat.register_schema("fg", Arc::new(Ms::new())).map_err(df)?;
    list.register_catalog("datafusion".into(), cat);
    Ok(dfn::prelude::SessionContext::new_with_state(
        dfn::execution::SessionStateBuilder::new_from_existing(view_base(parallel).clone())
            .with_catalog_list(list)
            .build(),
    ))
}

#[derive(Debug)]
pub(crate) struct LazyTable {
    pub(crate) schema: arrow_schema::SchemaRef,
    pub(crate) reader: Arc<crate::scan::FragmentReader>,
    pub(crate) frags: Vec<fg_model::ids::FileId>,
    pub(crate) parallel: bool,
}

#[async_trait::async_trait]
impl dfn::catalog::TableProvider for LazyTable {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> dfn::datasource::TableType {
        dfn::datasource::TableType::Base
    }
    async fn scan(
        &self,
        _: &dyn dfn::catalog::Session,
        projection: Option<&Vec<usize>>,
        _: &[dfn::prelude::Expr],
        limit: Option<usize>,
    ) -> dfn::error::Result<Arc<dyn dfn::physical_plan::ExecutionPlan>> {
        let (schema, cols) = match projection {
            Some(p) => {
                let s = Arc::new(self.schema.project(p)?);
                let c = s.fields().iter().map(|f| f.name().clone()).collect();
                (s, Some(c))
            }
            None => (self.schema.clone(), None),
        };
        let mk = |c: Vec<_>| crate::scan::lazy_stream(schema.clone(), self.reader.clone(), c, cols.clone());
        let p = if self.parallel { self.frags.len().clamp(1, 4) } else { 1 };
        let streams = if p == 1 {
            vec![mk(self.frags.clone())]
        } else {
            self.frags.chunks(self.frags.len().div_ceil(p)).map(|c| mk(c.to_vec())).collect()
        };
        Ok(Arc::new(dfn::physical_plan::streaming::StreamingTableExec::try_new(
            schema,
            streams,
            None,
            vec![],
            false,
            limit,
        )?))
    }
}

#[derive(Clone, Debug, Eq)]
pub(crate) enum FastPos {
    Inline([i64; 4], u8),
    Heap(Vec<i64>),
}

impl FastPos {
    pub(crate) fn as_slice(&self) -> &[i64] {
        match self {
            Self::Inline(a, n) => &a[..*n as usize],
            Self::Heap(v) => v,
        }
    }
    pub(crate) fn from_slice(s: &[i64]) -> Self {
        if s.len() <= 4 {
            let mut a = [0i64; 4];
            a[..s.len()].copy_from_slice(s);
            Self::Inline(a, s.len() as u8)
        } else {
            Self::Heap(s.to_vec())
        }
    }
}

impl PartialEq for FastPos {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl PartialOrd for FastPos {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for FastPos {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

pub(crate) fn fast_pos_from_arrow(list: &arrow_array::ListArray) -> Result<Vec<FastPos>> {
    use arrow_array::Array;
    let vals = list
        .values()
        .as_primitive_opt::<arrow_array::types::Int64Type>()
        .ok_or_else(|| fg_model::Error::Invalid("bad _pos values".into()))?
        .values();
    let offs = list.value_offsets();
    let mut out = Vec::with_capacity(list.len());
    for i in 0..list.len() {
        out.push(FastPos::from_slice(&vals[offs[i] as usize..offs[i + 1] as usize]));
    }
    Ok(out)
}

pub(crate) fn pos_list(rows: &[crate::sink::Id]) -> arrow_array::ListArray {
    let (mut flat, mut offs) = (Vec::with_capacity(rows.len() * 3), Vec::with_capacity(rows.len() + 1));
    offs.push(0i32);
    rows.iter().for_each(|r| (flat.extend_from_slice(r.1.as_slice()), offs.push(flat.len() as i32)).1);
    arrow_array::ListArray::new(
        Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Int64, true)),
        lance::deps::datafusion::arrow::buffer::OffsetBuffer::new(offs.into()),
        Arc::new(arrow_array::Int64Array::from(flat)),
        None,
    )
}

pub(crate) fn has_blob(s: &arrow_schema::Schema) -> bool {
    fn check(dt: &arrow_schema::DataType) -> bool {
        match dt {
            arrow_schema::DataType::Struct(fs) => {
                fg_model::formats::is_any_blob(fs) || fs.iter().any(|f| check(f.data_type()))
            }
            arrow_schema::DataType::List(f) | arrow_schema::DataType::LargeList(f) => check(f.data_type()),
            _ => false,
        }
    }
    s.fields().iter().any(|f| check(f.data_type()))
}

pub(crate) fn text(batch: &RecordBatch, column: &str, row: usize) -> Option<String> {
    let b = dfn::arrow::compute::cast(batch.column_by_name(column)?, &arrow_schema::DataType::Utf8).ok()?;
    Some(b.as_string::<i32>().value(row).to_owned())
}

pub(crate) fn cell_file(f: &crate::storage::FileRef) -> Result<fg_model::wire::CellFile> {
    let crate::storage::FileKind::Cells { fragment, column, op_key, failed, .. } = f.kind.clone() else {
        unreachable!("cellrun_io writes cell runs")
    };
    let value_type = fg_store::schema::field_text(f.schema.field_with_name(&column)?);
    let (id, rows, size, tail, extra, stats) =
        (f.id, f.rows, f.size, f.tail.clone(), f.extra.clone(), f.stats.clone());
    Ok(fg_model::wire::CellFile {
        id,
        fragment,
        column,
        op_key,
        value_type,
        rows,
        failed,
        size,
        tail,
        extra,
        stats,
        ..Default::default()
    })
}

pub(crate) struct StreamPack {
    id: fg_model::ids::FileId,
    key: fg_model::ids::Key,
    sink: fg_store::objstore::Sink,
}
impl StreamPack {
    pub(crate) fn new(
        store: &fg_store::objstore::Store,
        id: fg_model::ids::FileId,
        hash: String,
    ) -> Result<Self> {
        let key = crate::publish::blobs::blob_key(&hash)?;
        let path = object_store::path::Path::from(fg_store::store::blob_pack_path(id.0));
        Ok(Self { id, key, sink: store.sink(path) })
    }
    pub(crate) async fn push(&mut self, bytes: bytes::Bytes) -> Result<()> {
        self.sink.write_bytes(bytes).await
    }
    pub(crate) async fn finish(
        mut self,
        _s: &fg_store::objstore::Store,
    ) -> Result<(fg_model::wire::PackFile, fg_model::formats::Span)> {
        let len = self.sink.len();
        let idx = std::collections::BTreeMap::from([(self.key, (self.id.0, 0, len))]);
        self.sink.write(&crate::publish::blobs::encode_pack_tail(&idx)?).await?;
        let size = self.sink.finish().await?;
        let pf = fg_model::wire::PackFile { id: self.id, size, tail: len..size };
        Ok((pf, fg_model::formats::Span { pack: self.id, off: 0, len }))
    }
}
