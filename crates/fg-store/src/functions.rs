//! SQL functions DataFusion lacks: `map_concat`, text-typed JSON `->`/`->>` on strings
//! (`json_get_json`, `json_as_text`), and `x IN (subquery)` outside a filter.

use crate::Ctx;
use arrow_array::{Array, ArrayRef, MapArray, StructArray, cast::AsArray};
use arrow_schema::DataType;
use datafusion::arrow::compute::interleave;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::error::Result as DfResult;
use datafusion::execution::FunctionRegistry;
use datafusion::functions_aggregate::expr_fn::array_agg;
use datafusion::functions_nested::expr_fn::array_has;
use datafusion::logical_expr::expr::InSubquery;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{ColumnarValue, ExprSchemable, ScalarFunctionArgs, ScalarUDF};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Subquery};
use datafusion::logical_expr::{ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use datafusion_functions_json::udfs::{json_as_text_udf, json_get_json_udf};
use fg_model::Result;
use lance::deps::datafusion;
use std::sync::Arc;

pub fn register(ctx: &mut SessionContext) -> Result<()> {
    SessionContext::register_udf(ctx, ScalarUDF::from(MapConcat::default()));
    ctx.register_expr_planner(Arc::new(JsonArrows)).ctx("sql")?;
    ctx.add_analyzer_rule(Arc::new(InListOfSubquery));
    Ok(())
}

/// `map_concat(a, b, …)`: the entries of every map; a later map wins a key.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MapConcat(Signature);

impl Default for MapConcat {
    fn default() -> Self {
        MapConcat(Signature::variadic_any(Volatility::Immutable))
    }
}

impl ScalarUDFImpl for MapConcat {
    fn name(&self) -> &str {
        "map_concat"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(args[0].clone())
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let maps = ColumnarValue::values_to_arrays(&a.args)?;
        let maps: Vec<&MapArray> = maps.iter().map(|m| m.as_map()).collect();
        let (mut picks, mut offsets, mut nulls) = (vec![], vec![0i32], vec![]);
        for row in 0..a.number_rows {
            let mut entries: Vec<(ScalarValue, (usize, usize))> = vec![];
            for (m, map) in maps.iter().enumerate() {
                for e in map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize {
                    let key = ScalarValue::try_from_array(map.keys(), e)?;
                    entries.retain(|(k, _)| *k != key);
                    entries.push((key, (m, e)));
                }
            }
            nulls.push(maps.iter().all(|m| m.is_valid(row)));
            picks.extend(entries.into_iter().map(|e| e.1));
            offsets.push(picks.len() as i32);
        }
        let column = |f: fn(&MapArray) -> &ArrayRef| -> DfResult<ArrayRef> {
            Ok(interleave(&maps.iter().map(|m| f(m).as_ref()).collect::<Vec<_>>(), &picks)?)
        };
        let DataType::Map(field, sorted) = a.return_field.data_type().clone() else {
            unreachable!("map_concat returns a map")
        };
        let DataType::Struct(fields) = field.data_type().clone() else {
            unreachable!("map entries are structs")
        };
        let entries =
            StructArray::try_new(fields, vec![column(MapArray::keys)?, column(MapArray::values)?], None)?;
        let offsets = arrow_buffer::OffsetBuffer::new(offsets.into());
        let map = MapArray::try_new(field, offsets, entries, Some(nulls.into()), sorted)?;
        Ok(ColumnarValue::Array(Arc::new(map)))
    }
}

/// `json -> key` (the value as JSON text) and `json ->> key` (a string unquoted) on strings.
#[derive(Debug)]
struct JsonArrows;

impl ExprPlanner for JsonArrows {
    fn plan_binary_op(&self, e: RawBinaryExpr, schema: &DFSchema) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let text =
            matches!(e.left.get_type(schema)?, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        let udf = match (&e.op, text) {
            (BinaryOperator::Arrow, true) => json_get_json_udf(),
            (BinaryOperator::LongArrow, true) => json_as_text_udf(),
            _ => return Ok(PlannerResult::Original(e)),
        };
        Ok(PlannerResult::Planned(udf.call(vec![e.left, e.right])))
    }
}

/// DataFusion plans `x IN (subquery)` only in filters; elsewhere an uncorrelated one becomes
/// `array_has((SELECT array_agg(c) FROM ...), x)`, joined once.
#[derive(Debug)]
struct InListOfSubquery;

impl AnalyzerRule for InListOfSubquery {
    fn name(&self) -> &str {
        "in_list_of_subquery"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        let rewrite = |e: Expr| -> DfResult<Transformed<Expr>> {
            let Expr::InSubquery(InSubquery { expr, subquery, negated }) = e else {
                return Ok(Transformed::no(e));
            };
            if !subquery.outer_ref_columns.is_empty() {
                return Ok(Transformed::no(Expr::InSubquery(InSubquery { expr, subquery, negated })));
            }
            let values = Expr::Column(Column::from(subquery.subquery.schema().qualified_field(0)));
            let list = LogicalPlanBuilder::from(subquery.subquery.as_ref().clone())
                .aggregate(Vec::<Expr>::new(), vec![array_agg(values)])?
                .build()?;
            let list = Expr::ScalarSubquery(Subquery { subquery: Arc::new(list), ..subquery });
            let has = array_has(list, *expr);
            Ok(Transformed::yes(if negated { !has } else { has }))
        };
        let projections = |node: LogicalPlan| match node {
            LogicalPlan::Projection(_) => {
                let same_name = |e: Expr| {
                    let name = e.schema_name().to_string();
                    e.transform_up(rewrite)?.map_data(|new| new.alias_if_changed(name))
                };
                node.map_expressions(same_name)?.map_data(|p| p.recompute_schema())
            }
            node => Ok(Transformed::no(node)),
        };
        Ok(plan.transform_up(projections)?.data)
    }
}

/// Register DataFusion `CatalogProvider` + `SchemaProvider` entries for 3-part `<proj>.<ns>.<table>`
/// names so both `SELECT * FROM proj.ns.tbl` (unquoted) and `SELECT * FROM "proj.ns.tbl"` work.
pub fn register_dotted_catalogs(
    ctx: &SessionContext,
    public: &Arc<dyn datafusion::catalog::SchemaProvider>,
    names: &[String],
) {
    use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
    use std::collections::BTreeMap;

    #[derive(Debug)]
    struct NsSchema {
        prefix: String,
        short_names: Vec<String>,
        public: Arc<dyn SchemaProvider>,
    }

    #[async_trait::async_trait]
    impl SchemaProvider for NsSchema {
        fn table_names(&self) -> Vec<String> {
            self.short_names.clone()
        }
        async fn table(&self, name: &str) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
            self.public.table(&format!("{}{name}", self.prefix)).await
        }
        fn table_exist(&self, name: &str) -> bool {
            self.public.table_exist(&format!("{}{name}", self.prefix))
        }
    }

    #[derive(Debug)]
    struct ProjCatalog {
        schemas: BTreeMap<String, Arc<dyn SchemaProvider>>,
    }

    impl CatalogProvider for ProjCatalog {
        fn schema_names(&self) -> Vec<String> {
            self.schemas.keys().cloned().collect()
        }
        fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
            self.schemas.get(name).cloned()
        }
    }

    let mut grouped: BTreeMap<&str, BTreeMap<&str, Vec<String>>> = BTreeMap::new();
    for full in names {
        let mut parts = full.splitn(3, '.');
        if let (Some(proj), Some(ns), Some(tbl)) = (parts.next(), parts.next(), parts.next())
            && !matches!(proj, "datafusion" | "fg")
            && !tbl.contains('.')
        {
            grouped.entry(proj).or_default().entry(ns).or_default().push(tbl.to_owned());
        }
    }
    for (proj, ns_map) in grouped {
        let schemas = ns_map
            .into_iter()
            .map(|(ns, short_names)| {
                let s: Arc<dyn SchemaProvider> = Arc::new(NsSchema {
                    prefix: format!("{proj}.{ns}."),
                    short_names,
                    public: public.clone(),
                });
                (ns.to_owned(), s)
            })
            .collect();
        ctx.register_catalog(proj, Arc::new(ProjCatalog { schemas }));
    }
}

pub fn warm_ctx() {
    let _ = base_ctx();
    let _ = plan_ctx();
}

pub fn plan_ctx() -> &'static tokio::sync::Mutex<SessionContext> {
    static CTX: std::sync::OnceLock<tokio::sync::Mutex<SessionContext>> = std::sync::OnceLock::new();
    CTX.get_or_init(|| tokio::sync::Mutex::new(new_ctx()))
}

pub fn base_state() -> lance::deps::datafusion::execution::SessionState {
    base_ctx().state()
}

fn base_ctx() -> &'static SessionContext {
    static BASE: std::sync::OnceLock<SessionContext> = std::sync::OnceLock::new();
    BASE.get_or_init(|| {
        let cfg = lance::deps::datafusion::prelude::SessionConfig::new()
            .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false);
        let mut ctx = SessionContext::new_with_config(cfg);
        let _ = register(&mut ctx);
        ctx
    })
}

pub fn new_ctx() -> SessionContext {
    use lance::deps::datafusion::catalog::{
        CatalogProvider, CatalogProviderList, MemoryCatalogProvider as Mc, MemoryCatalogProviderList as Mcl,
        MemorySchemaProvider as Ms,
    };
    let (cat, list) = (Arc::new(Mc::new()), Arc::new(Mcl::new()));
    let _ = cat.register_schema("public", Arc::new(Ms::new()));
    let _ = cat.register_schema("fg", Arc::new(Ms::new()));
    list.register_catalog("datafusion".into(), cat);
    SessionContext::new_with_state(
        lance::deps::datafusion::execution::SessionStateBuilder::new_from_existing(base_state())
            .with_catalog_list(list)
            .build(),
    )
}

#[cfg(test)]
#[path = "tests/functions.rs"]
mod tests;

pub(crate) fn pred_ok(
    st: &fg_model::edge::GroupStats,
    op: lance::deps::datafusion::logical_expr::Operator,
    sv: &lance::deps::datafusion::common::ScalarValue,
) -> bool {
    use lance::deps::datafusion::{common::ScalarValue as Sv, logical_expr::Operator as Op};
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

pub fn remap_root_cols(
    batch: arrow_array::RecordBatch,
    root_cols: &[(String, usize)],
) -> fg_model::Result<arrow_array::RecordBatch> {
    if root_cols.is_empty() {
        return Ok(batch);
    }
    let by_ord: std::collections::BTreeMap<_, _> = root_cols.iter().map(|(n, o)| (*o, n.as_str())).collect();
    let mut ord = 0usize;
    let fields: Vec<arrow_schema::Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| {
            if f.name().starts_with('_') {
                (**f).clone()
            } else {
                let n = by_ord.get(&ord).copied().unwrap_or(f.name().as_str());
                ord += 1;
                (**f).clone().with_name(n)
            }
        })
        .collect();
    arrow_array::RecordBatch::try_new(
        std::sync::Arc::new(arrow_schema::Schema::new(fields)),
        batch.columns().to_vec(),
    )
    .map_err(|e| fg_model::Error::Invalid(format!("remap_root_cols: {e}")))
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
        let compact = fg_logic::value_edge::classify_sql(fg_logic::value_edge::SqlOp::Filter {
            selectivity: Some(selectivity),
        })
        .auto_compact_dense;
        Self { bits, live_count, selectivity, needs_dense_compaction: compact && total > 0 }
    }
    pub fn filter_dense(
        &self,
        batch: &arrow_array::RecordBatch,
    ) -> fg_model::Result<arrow_array::RecordBatch> {
        lance::deps::datafusion::arrow::compute::filter_record_batch(
            batch,
            &arrow_array::BooleanArray::from(self.bits.clone()),
        )
        .map_err(fg_model::Error::from)
    }
}
pub async fn compact_dense_group(
    st: &crate::objstore::Store,
    b: &arrow_array::RecordBatch,
    m: &ComposedMask,
) -> fg_model::Result<Option<(fg_model::ids::Key, fg_model::edge::GroupStats)>> {
    if !m.needs_dense_compaction || m.live_count == 0 {
        Ok(None)
    } else {
        Ok(Some(crate::store::write_group(st, &m.filter_dense(b)?).await?))
    }
}

#[derive(Clone, Debug)]
pub struct PartitionedAggState {
    pub buckets: Vec<std::collections::BTreeMap<String, crate::sql::PartialAgg>>,
}
impl PartitionedAggState {
    pub fn new(n: usize) -> Self {
        Self { buckets: vec![std::collections::BTreeMap::new(); n.max(1)] }
    }
    pub fn bucket_of(&self, k: &str) -> usize {
        let h = fg_model::ids::Key::derive(fg_model::ids::Domain::Cell, &[k.as_bytes()]);
        (u64::from_le_bytes(h.0[0..8].try_into().unwrap()) as usize) % self.buckets.len()
    }
    pub fn apply_insert(&mut self, k: &str, v: f64) {
        let b = self.bucket_of(k);
        self.buckets[b].entry(k.to_owned()).or_default().apply_insert(v);
    }
    pub fn apply_delete(&mut self, k: &str, v: f64) -> crate::sql::AggUpdate {
        let b = self.bucket_of(k);
        self.buckets[b].get_mut(k).map_or(crate::sql::AggUpdate::NeedsRecompute, |a| a.apply_delete(v))
    }
    pub fn merge_partial(&mut self, k: &str, p: &crate::sql::PartialAgg) {
        let b = self.bucket_of(k);
        let cur = self.buckets[b].entry(k.to_owned()).or_default();
        *cur = crate::sql::PartialAgg::merge(&[cur.clone(), p.clone()]);
    }
    pub fn get(&self, k: &str) -> Option<&crate::sql::PartialAgg> {
        self.buckets[self.bucket_of(k)].get(k)
    }
    pub fn having<F: Fn(&crate::sql::PartialAgg) -> bool>(
        &self,
        pred: F,
    ) -> Vec<(String, crate::sql::PartialAgg)> {
        let ok = |(k, a): (&String, &crate::sql::PartialAgg)| {
            (a.count > 0 && pred(a)).then(|| (k.clone(), a.clone()))
        };
        self.buckets.iter().flatten().filter_map(ok).collect()
    }
}
