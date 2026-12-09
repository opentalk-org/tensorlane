//! Value-Edge SQL: streaming `GroupTableProvider` (projection pushdown, zone-map pruning, parallel reads),
//! Tier 1–4 SQL (`fast_count`, `<5%` dense compaction, Bloom joins, `P`-bucket agg), and `FOR VERSION AS OF`.
use crate::{Ctx, commit::StoreCatalog, objstore::Store, store::*};
use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use df::arrow::compute::filter_record_batch;
use df::common::ScalarValue as Sv;
use df::error::DataFusionError as DfErr;
use df::logical_expr::{BinaryExpr, Expr, Operator as Op, TableProviderFilterPushDown as Push};
use df::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use fg_logic::value_edge::{SqlOp, classify_sql};
use fg_model::edge::{ChildEndOffsets, DelBitmap, GroupStats};
use fg_model::ids::{Domain, Key};
use fg_model::{Error, Result};
use futures::{StreamExt, TryStreamExt, stream};
use lance::deps::datafusion as df;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
pub type TableSpecs = BTreeMap<String, TableSpec>;
pub type RunSnapshot = BTreeMap<String, Vec<GroupBinding>>;
type Batches = Result<Vec<RecordBatch>>;
type OptBatch = Result<Option<RecordBatch>>;
type DfPlan = df::error::Result<Arc<dyn df::physical_plan::ExecutionPlan>>;
type DenseOut = Result<Option<(Key, GroupStats)>>;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GroupBinding {
    pub group: Key,
    pub del_bitmap: DelBitmap,
    pub mask_bits: Option<Vec<bool>>,
    pub stats: BTreeMap<String, GroupStats>,
    pub edge_overrides: BTreeMap<String, EdgeSource>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum EdgeSource {
    EdgeFile(Key),
    Epack { epack_ref: String, edge: Key },
}
#[derive(Clone, Debug)]
pub struct TableSpec {
    pub schema: SchemaRef,
    pub base_cols: Vec<String>,
    pub groups: Vec<GroupBinding>,
}
fn pred_ok(st: &GroupStats, op: Op, sv: &Sv) -> bool {
    fn r<T: PartialOrd>(lo: Option<&T>, hi: Option<&T>, op: Op, v: &T) -> bool {
        match op {
            Op::Gt => hi.is_none_or(|m| m > v),
            Op::GtEq => hi.is_none_or(|m| m >= v),
            Op::Lt => lo.is_none_or(|m| m < v),
            Op::LtEq => lo.is_none_or(|m| m <= v),
            Op::Eq => lo.is_none_or(|l| v >= l) && hi.is_none_or(|h| v <= h),
            _ => true,
        }
    }
    match sv {
        Sv::Float64(Some(v)) => r(st.min_f64.as_ref(), st.max_f64.as_ref(), op, v),
        Sv::Int64(Some(v)) => r(st.min_i64.as_ref(), st.max_i64.as_ref(), op, v),
        Sv::Utf8(Some(s)) | Sv::Utf8View(Some(s)) => r(st.min_str.as_ref(), st.max_str.as_ref(), op, s),
        _ => true,
    }
}
fn zone_preds(filters: &[Expr]) -> Vec<(String, Op, Sv)> {
    let (mut out, mut stk): (Vec<_>, Vec<&Expr>) = (vec![], filters.iter().collect());
    while let Some(e) = stk.pop() {
        let Expr::BinaryExpr(BinaryExpr { left, op, right }) = e else { continue };
        if *op == Op::And {
            stk.extend([left.as_ref(), right.as_ref()]);
        } else if let Some((c, v, o)) = match (left.as_ref(), right.as_ref()) {
            (Expr::Column(c), Expr::Literal(v, _)) => Some((&c.name, v, *op)),
            (Expr::Literal(v, _), Expr::Column(c)) => op.swap().map(|o| (&c.name, v, o)),
            _ => None,
        } && matches!(o, Op::Gt | Op::GtEq | Op::Lt | Op::LtEq | Op::Eq)
            && !v.is_null()
        {
            out.push((c.clone(), o, v.clone()));
        }
    }
    out
}
fn one_batch(mut bs: Vec<RecordBatch>) -> OptBatch {
    Ok(if bs.len() <= 1 { bs.pop() } else { Some(df::arrow::compute::concat_batches(&bs[0].schema(), &bs)?) })
}
async fn load_group(st: &Store, base: &[String], sc: &SchemaRef, g: &GroupBinding) -> OptBatch {
    let sp = match &g.del_bitmap {
        DelBitmap::Spilled { hash, .. } => Some(read_spilled_deletion(st, *hash).await?),
        _ => None,
    };
    let keep = |i: usize| {
        let d = sp.as_ref().map_or_else(
            || g.del_bitmap.contains_inline(i as u32).unwrap_or(false),
            |v| v.binary_search(&(i as u32)).is_ok(),
        );
        !d && g.mask_bits.as_ref().is_none_or(|b| b.get(i).copied().unwrap_or(false))
    };
    if sc.fields().is_empty() {
        let stat_n = || g.stats.values().next().map_or(0, |s| s.row_count as usize);
        let tot = g.mask_bits.as_ref().map_or_else(stat_n, Vec::len);
        let n = (0..tot).filter(|&i| keep(i)).count();
        let o = RecordBatchOptions::new().with_row_count(Some(n));
        return Ok((n > 0).then(|| RecordBatch::try_new_with_options(sc.clone(), vec![], &o)).transpose()?);
    }
    let (mut cols, mut n_rows): (BTreeMap<String, ArrayRef>, Option<usize>) = (BTreeMap::new(), None);
    let need_base: Vec<&str> =
        sc.fields().iter().map(|f| f.name().as_str()).filter(|n| base.iter().any(|b| b == n)).collect();
    if !need_base.is_empty()
        && let Some(b) = one_batch(read_group_projected(st, g.group, &need_base).await?)?
    {
        n_rows = Some(b.num_rows());
        for (i, f) in b.schema().fields().iter().enumerate() {
            cols.insert(f.name().clone(), b.column(i).clone());
        }
    }
    for f in sc.fields() {
        let Some(src) = g.edge_overrides.get(f.name()).filter(|_| !cols.contains_key(f.name())) else {
            continue;
        };
        let bs = match src {
            EdgeSource::EdgeFile(e) => read_edge(st, *e, g.group).await?,
            EdgeSource::Epack { epack_ref, edge } => read_epack_edge(st, epack_ref, *edge, g.group).await?,
        };
        if let Some(b) = one_batch(bs)? {
            n_rows.get_or_insert(b.num_rows());
            cols.insert(f.name().clone(), b.column(b.schema().index_of(f.name()).unwrap_or(0)).clone());
        }
    }
    let Some(rows) = n_rows else { return Ok(None) };
    let mut miss = |f: &Field| cols.remove(f.name()).ok_or_else(|| Error::NotFound(f.name().clone()));
    let arrays = sc.fields().iter().map(|f| miss(f)).collect::<Result<_>>()?;
    let mut batch = RecordBatch::try_new(sc.clone(), arrays)?;
    if g.mask_bits.is_some() || !g.del_bitmap.is_empty() {
        batch = filter_record_batch(&batch, &BooleanArray::from((0..rows).map(keep).collect::<Vec<_>>()))?;
    }
    Ok((batch.num_rows() > 0).then_some(batch))
}
#[derive(Clone, Debug)]
struct GroupStream(Store, Vec<String>, SchemaRef, Vec<GroupBinding>);
impl GroupStream {
    fn run(self) -> df::execution::SendableRecordBatchStream {
        let Self(st, base, sc, gs) = self;
        let s2 = sc.clone();
        let one = move |g| {
            let (st, base, sc) = (st.clone(), base.clone(), s2.clone());
            async move { load_group(&st, &base, &sc, &g).await.map_err(|e| DfErr::External(e.into())) }
        };
        let s = stream::iter(gs).map(one).buffer_unordered(16).try_filter_map(|o| async move { Ok(o) });
        Box::pin(df::physical_plan::stream::RecordBatchStreamAdapter::new(sc, s))
    }
}
impl PartitionStream for GroupStream {
    fn schema(&self) -> &SchemaRef {
        &self.2
    }
    fn execute(&self, _: Arc<df::execution::TaskContext>) -> df::execution::SendableRecordBatchStream {
        self.clone().run()
    }
}
impl TableSpec {
    pub fn fast_count(&self) -> Option<u64> {
        self.groups.iter().try_fold(0u64, |acc, g| match (&g.del_bitmap, &g.mask_bits) {
            (DelBitmap::Spilled { .. }, _) => None,
            (d, Some(m)) => Some(
                acc + (0..m.len()).filter(|&i| m[i] && d.contains_inline(i as u32) == Some(false)).count()
                    as u64,
            ),
            (d, None) => Some(acc + g.stats.values().next()?.row_count.saturating_sub(d.count() as u64)),
        })
    }
    pub async fn scan_projected(&self, s: &Store, c: Option<&[String]>, gt: Option<(&str, f64)>) -> Batches {
        let idx: Vec<usize> = match c {
            Some(cs) => cs.iter().map(|c| self.schema.index_of(c)).collect::<std::result::Result<_, _>>()?,
            None => (0..self.schema.fields().len()).collect(),
        };
        let ok =
            |g: &GroupBinding| gt.is_none_or(|(c, v)| g.stats.get(c).is_none_or(|x| x.may_match_f64_gt(v)));
        let gs: Vec<_> = self.groups.iter().filter(|g| ok(g)).cloned().collect();
        let vs = GroupStream(s.clone(), self.base_cols.clone(), Arc::new(self.schema.project(&idx)?), gs);
        vs.run().try_collect().await.map_err(|e| Error::Failed(e.to_string()))
    }
}
#[derive(Clone, Debug)]
pub struct GroupTableProvider {
    pub store: Store,
    pub spec: TableSpec,
}
#[async_trait]
impl df::catalog::TableProvider for GroupTableProvider {
    fn schema(&self) -> SchemaRef {
        self.spec.schema.clone()
    }
    fn table_type(&self) -> df::logical_expr::TableType {
        df::logical_expr::TableType::Base
    }
    fn supports_filters_pushdown(&self, flt: &[&Expr]) -> df::error::Result<Vec<Push>> {
        let one = |e: &&Expr| match zone_preds(&[(*e).clone()]).is_empty() {
            true => Push::Unsupported,
            false => Push::Inexact,
        };
        Ok(flt.iter().map(one).collect())
    }
    async fn scan(
        &self,
        _: &dyn df::catalog::Session,
        p: Option<&Vec<usize>>,
        f: &[Expr],
        l: Option<usize>,
    ) -> DfPlan {
        let sc = Arc::new(
            p.map_or_else(|| Ok(self.spec.schema.as_ref().clone()), |p| self.spec.schema.project(p))?,
        );
        let preds = zone_preds(f);
        let ok =
            |g: &GroupBinding| preds.iter().all(|(c, o, v)| g.stats.get(c).is_none_or(|s| pred_ok(s, *o, v)));
        let gs: Vec<_> = self.spec.groups.iter().filter(|g| ok(g)).cloned().collect();
        if gs.is_empty() {
            return Ok(Arc::new(df::physical_plan::empty::EmptyExec::new(sc)));
        }
        let v = Arc::new(GroupStream(self.store.clone(), self.spec.base_cols.clone(), sc.clone(), gs));
        Ok(Arc::new(StreamingTableExec::try_new(sc, vec![v], None, None, false, l)?))
    }
}
pub async fn query_ve_sql(store: &Store, tables: &TableSpecs, sql: &str) -> Batches {
    let u = sql.to_ascii_uppercase();
    let t: Vec<&str> = sql.trim().trim_end_matches(';').split_whitespace().collect();
    let u2: Vec<&str> = u.trim().trim_end_matches(';').split_whitespace().collect();
    let fc = match u2.as_slice() {
        ["SELECT", "COUNT(*)", "FROM", _] => Some(("count(*)", t[3])),
        ["SELECT", "COUNT(*)", "AS", _, "FROM", _] => Some((t[3], t[5])),
        _ => None,
    };
    if let Some((col, tbl)) = fc
        && let Some(cnt) = tables.get(tbl.trim_matches('"')).and_then(TableSpec::fast_count)
    {
        let sc = Arc::new(Schema::new(vec![Field::new(col, DataType::Int64, false)]));
        return Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![cnt as i64]))])?]);
    }
    let ctx = new_ctx();
    for (name, spec) in tables {
        let p = Arc::new(GroupTableProvider { store: store.clone(), spec: spec.clone() });
        ctx.register_table(df::common::TableReference::bare(name.as_str()), p).ctx("sql")?;
    }
    if let Some(pub_sc) = ctx.catalog("datafusion").and_then(|c| c.schema("public")) {
        crate::functions::register_dotted_catalogs(
            &ctx,
            &pub_sc,
            &tables.keys().cloned().collect::<Vec<_>>(),
        );
    }
    ctx.sql(sql).await.map_err(|e| Error::Invalid(e.to_string()))?.collect().await.ctx("sql")
}
pub use crate::functions::{base_state, new_ctx, warm_ctx};

pub async fn query_ve_sql_at_version(
    st: &Store,
    cat: &StoreCatalog,
    tables: &TableSpecs,
    sql: &str,
) -> Batches {
    let kw = "FOR VERSION AS OF";
    let Some(p) = sql.to_ascii_uppercase().find(kw) else { return query_ve_sql(st, tables, sql).await };
    let a = sql[p + kw.len()..].trim_start();
    let (run_id, rest) = if let Some(q) = a.chars().next().filter(|&c| c == '\'' || c == '"') {
        let Some(end) = a[1..].find(q) else { return query_ve_sql(st, tables, sql).await };
        (&a[1..1 + end], &a[2 + end..])
    } else {
        let end = a.find(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | ')')).unwrap_or(a.len());
        (&a[..end], &a[end..])
    };
    let clean = format!("{} {}", sql[..p].trim_end(), rest.trim_start());
    let raw = load_run_snapshot(st, cat, run_id).await?.ok_or_else(|| Error::NotFound(run_id.into()))?;
    let mut resolved = tables.clone();
    for (n, g) in serde_json::from_slice::<RunSnapshot>(&raw).ctx("decode run snapshot")? {
        let _ = resolved.get_mut(&n).map(|s| s.groups = g);
    }
    query_ve_sql(st, &resolved, clean.trim()).await
}
pub fn propagate_parent_deletions(offsets: &ChildEndOffsets, deleted: &[u32]) -> Vec<u32> {
    let f = |&p: &u32| offsets.slice(p as usize).map(|(s, e)| s as u32..e as u32);
    let mut out: Vec<u32> = deleted.iter().filter_map(f).flatten().collect();
    out.sort_unstable();
    out.dedup();
    out
}
#[derive(Clone, Debug, PartialEq)]
pub struct ComposedMask {
    pub bits: Vec<bool>,
    pub live_count: usize,
    pub selectivity: f64,
    pub needs_dense_compaction: bool,
}
impl ComposedMask {
    pub fn evaluate<F: FnMut(usize) -> bool>(parent: Option<&[bool]>, total: usize, mut pred: F) -> Self {
        let ok = |i| parent.is_none_or(|p| p.get(i).copied().unwrap_or(false)) && pred(i);
        let bits: Vec<bool> = (0..total).map(ok).collect();
        let live_count = bits.iter().filter(|&&b| b).count();
        let selectivity = if total == 0 { 1.0 } else { live_count as f64 / total as f64 };
        let compact = classify_sql(SqlOp::Filter { selectivity: Some(selectivity) }).auto_compact_dense;
        Self { bits, live_count, selectivity, needs_dense_compaction: compact && total > 0 }
    }
    pub fn filter_dense(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        filter_record_batch(batch, &BooleanArray::from(self.bits.clone())).map_err(Error::from)
    }
}
pub async fn compact_dense_group(st: &Store, b: &RecordBatch, m: &ComposedMask) -> DenseOut {
    if !m.needs_dense_compaction || m.live_count == 0 {
        return Ok(None);
    }
    Ok(Some(write_group(st, &m.filter_dense(b)?).await?))
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AggUpdate {
    Updated,
    NeedsRecompute,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PartialAgg {
    pub count: u64,
    pub sum: f64,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub non_finite_count: u64,
}
impl PartialAgg {
    pub fn apply_insert(&mut self, v: f64) {
        self.count += 1;
        if !v.is_finite() {
            return self.non_finite_count += 1;
        }
        self.sum += v;
        (self.min, self.max) =
            (Some(self.min.map_or(v, |m| m.min(v))), Some(self.max.map_or(v, |m| m.max(v))));
    }
    pub fn apply_delete(&mut self, v: f64) -> AggUpdate {
        if self.count == 0 {
            return AggUpdate::NeedsRecompute;
        }
        self.count -= 1;
        if !v.is_finite() || self.min == Some(v) || self.max == Some(v) {
            self.non_finite_count -= u64::from(!v.is_finite() && self.non_finite_count > 0);
            return AggUpdate::NeedsRecompute;
        }
        self.sum -= v;
        AggUpdate::Updated
    }
    pub fn avg(&self) -> Option<f64> {
        (self.count > self.non_finite_count).then(|| self.sum / (self.count - self.non_finite_count) as f64)
    }
    pub fn merge(parts: &[PartialAgg]) -> PartialAgg {
        let mut o = PartialAgg::default();
        for p in parts {
            (o.count, o.sum, o.non_finite_count) =
                (o.count + p.count, o.sum + p.sum, o.non_finite_count + p.non_finite_count);
            o.min = p.min.map_or(o.min, |m| Some(o.min.map_or(m, |c| c.min(m))));
            o.max = p.max.map_or(o.max, |m| Some(o.max.map_or(m, |c| c.max(m))));
        }
        o
    }
}
#[derive(Clone, Debug)]
pub struct PartitionedAggState {
    pub buckets: Vec<BTreeMap<String, PartialAgg>>,
}
impl PartitionedAggState {
    pub fn new(n: usize) -> Self {
        Self { buckets: vec![BTreeMap::new(); n.max(1)] }
    }
    pub fn bucket_of(&self, k: &str) -> usize {
        let h = Key::derive(Domain::Cell, &[k.as_bytes()]);
        (u64::from_le_bytes(h.0[0..8].try_into().unwrap()) as usize) % self.buckets.len()
    }
    pub fn apply_insert(&mut self, k: &str, v: f64) {
        let b = self.bucket_of(k);
        self.buckets[b].entry(k.to_owned()).or_default().apply_insert(v);
    }
    pub fn apply_delete(&mut self, k: &str, v: f64) -> AggUpdate {
        let b = self.bucket_of(k);
        self.buckets[b].get_mut(k).map_or(AggUpdate::NeedsRecompute, |a| a.apply_delete(v))
    }
    pub fn merge_partial(&mut self, k: &str, p: &PartialAgg) {
        let b = self.bucket_of(k);
        let cur = self.buckets[b].entry(k.to_owned()).or_default();
        *cur = PartialAgg::merge(&[cur.clone(), p.clone()]);
    }
    pub fn get(&self, k: &str) -> Option<&PartialAgg> {
        self.buckets[self.bucket_of(k)].get(k)
    }
    pub fn having<F: Fn(&PartialAgg) -> bool>(&self, pred: F) -> Vec<(String, PartialAgg)> {
        self.buckets
            .iter()
            .flatten()
            .filter(|(_, a)| a.count > 0 && pred(a))
            .map(|(k, a)| (k.clone(), a.clone()))
            .collect()
    }
}
pub use crate::compact::{left_join_affected_groups, local_pre_dedup, merge_distinct};
#[cfg(test)]
#[path = "tests/sql.rs"]
mod tests;
