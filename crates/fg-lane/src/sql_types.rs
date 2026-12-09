//! Static SQL schema inference using DataFusion's logical planner over zero-row Arrow schemas.
//!
//! Every `sql\`...\`` view and `from sql\`...\`` table source is planned against its upstream
//! tables' Arrow schemas so `fg check` and `fg lsp` know exact static column types (zero `any`).

use crate::ast::{Arg, Expr, Lit, SqlPart};
use crate::check::TableSchema;
use crate::plan::expr_path;
use crate::pyast::PyField;
use crate::sql_arrow::{arrow_to_tlane, table_to_arrow_schema};
use futures::executor::block_on;
use lance::deps::datafusion::datasource::empty::EmptyTable;
use lance::deps::datafusion::logical_expr::LogicalPlan;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

pub(crate) type SqlLineage = Vec<(String, String, String)>;
pub(crate) type SqlSchemaAndLineage = (BTreeMap<String, String>, SqlLineage);

pub(crate) fn infer_sql_lineage(
    params: &[Arg],
    parts: &[SqlPart],
    tables: &BTreeMap<String, TableSchema>,
    records: &BTreeMap<String, Vec<PyField>>,
    vars: &BTreeMap<String, Expr>,
) -> Result<SqlLineage, String> {
    infer_sql_schema_and_lineage(params, parts, tables, records, vars).map(|(_, l)| l)
}

/// Infer both output column types and exact column lineage from a single DataFusion `LogicalPlan`.
pub(crate) fn infer_sql_schema_and_lineage(
    params: &[Arg],
    parts: &[SqlPart],
    tables: &BTreeMap<String, TableSchema>,
    records: &BTreeMap<String, Vec<PyField>>,
    vars: &BTreeMap<String, Expr>,
) -> Result<SqlSchemaAndLineage, String> {
    let mut struct_names: HashMap<Vec<String>, String> = HashMap::new();
    for (name, fs) in records {
        if !fs.is_empty() {
            let mut keys: Vec<String> = fs.iter().map(|f| f.name.clone()).collect();
            keys.sort();
            struct_names.entry(keys).or_insert_with(|| name.clone());
        }
    }
    let (plan, ident_to_table) = build_sql_plan(params, parts, tables, records, vars)?;
    let mut cols = BTreeMap::new();
    for field in plan.schema().fields() {
        let name = field.name().clone();
        let ty = arrow_to_tlane(field.data_type(), field.is_nullable(), &struct_names);
        cols.insert(name, ty);
    }
    let lineage = extract_lineage(&plan, &ident_to_table);
    Ok((cols, lineage))
}

fn extract_lineage(
    plan: &LogicalPlan,
    ident_to_table: &HashMap<String, String>,
) -> Vec<(String, String, String)> {
    let mut alias_to_table = HashMap::<String, String>::new();
    collect_plan_aliases(plan, ident_to_table, &mut alias_to_table);
    let mut agg_cols = HashMap::<String, Vec<(String, String)>>::new();
    collect_aggregate_lineage(plan, &alias_to_table, ident_to_table, &mut agg_cols);

    let mut edges = BTreeSet::new();
    if let Some(proj) = find_top_projection(plan) {
        for (field, expr) in proj.schema.fields().iter().zip(&proj.expr) {
            let dst_col = field.name();
            for col in expr.column_refs() {
                if let Some(mapped) = agg_cols.get(&col.name) {
                    for (st, sc) in mapped {
                        edges.insert((st.clone(), sc.clone(), dst_col.clone()));
                    }
                    continue;
                }
                if let Some((st, sc)) = resolve_col_ref(col, &alias_to_table, ident_to_table) {
                    edges.insert((st, sc, dst_col.clone()));
                }
            }
        }
    }
    edges.into_iter().collect()
}

fn resolve_col_ref(
    col: &lance::deps::datafusion::common::Column,
    alias_to_table: &HashMap<String, String>,
    ident_to_table: &HashMap<String, String>,
) -> Option<(String, String)> {
    let rel = col.relation.as_ref().map(|r| r.table().to_string());
    let src_table = rel
        .as_deref()
        .and_then(|r| alias_to_table.get(r).or_else(|| ident_to_table.get(r)))
        .cloned()
        .or_else(|| if ident_to_table.len() == 1 { ident_to_table.values().next().cloned() } else { None })?;
    Some((src_table, col.name.clone()))
}

fn collect_aggregate_lineage(
    plan: &LogicalPlan,
    alias_to_table: &HashMap<String, String>,
    ident_to_table: &HashMap<String, String>,
    out: &mut HashMap<String, Vec<(String, String)>>,
) {
    if let LogicalPlan::Aggregate(agg) = plan {
        let all_exprs = agg.group_expr.iter().chain(agg.aggr_expr.iter());
        for (field, expr) in agg.schema.fields().iter().zip(all_exprs) {
            let mut refs = Vec::new();
            for col in expr.column_refs() {
                if let Some(pair) = resolve_col_ref(col, alias_to_table, ident_to_table) {
                    refs.push(pair);
                }
            }
            if !refs.is_empty() {
                out.insert(field.name().clone(), refs);
            }
        }
    }
    for input in plan.inputs() {
        collect_aggregate_lineage(input, alias_to_table, ident_to_table, out);
    }
}

static PROVIDER: std::sync::OnceLock<fn() -> lance::deps::datafusion::execution::SessionState> =
    std::sync::OnceLock::new();

pub fn set_base_state(f: fn() -> lance::deps::datafusion::execution::SessionState) {
    let _ = PROVIDER.set(f);
}

pub fn warm_ctx() {
    let _ = shared_plan_ctx();
}

fn base_state() -> lance::deps::datafusion::execution::SessionState {
    if let Some(f) = PROVIDER.get() {
        return f();
    }
    static BASE: std::sync::OnceLock<SessionContext> = std::sync::OnceLock::new();
    BASE.get_or_init(SessionContext::new).state()
}

fn shared_plan_ctx() -> &'static std::sync::Mutex<SessionContext> {
    static CTX: std::sync::OnceLock<std::sync::Mutex<SessionContext>> = std::sync::OnceLock::new();
    CTX.get_or_init(|| {
        use lance::deps::datafusion::catalog::{
            CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
            MemorySchemaProvider,
        };
        let (cat, list) =
            (Arc::new(MemoryCatalogProvider::new()), Arc::new(MemoryCatalogProviderList::new()));
        let _ = cat.register_schema("public", Arc::new(MemorySchemaProvider::new()));
        list.register_catalog("datafusion".into(), cat);
        std::sync::Mutex::new(SessionContext::new_with_state(
            lance::deps::datafusion::execution::SessionStateBuilder::new_from_existing(base_state())
                .with_catalog_list(list)
                .build(),
        ))
    })
}

fn build_sql_plan(
    params: &[Arg],
    parts: &[SqlPart],
    tables: &BTreeMap<String, TableSchema>,
    records: &BTreeMap<String, Vec<PyField>>,
    vars: &BTreeMap<String, Expr>,
) -> Result<(LogicalPlan, HashMap<String, String>), String> {
    let mut sql = String::new();
    let mut ident_to_table = HashMap::<String, String>::new();
    let mut reg: Vec<(String, Arc<EmptyTable>)> = Vec::new();
    for part in parts {
        match part {
            SqlPart::Text(t) => sql.push_str(t),
            SqlPart::Interp(expr) => {
                let raw = expr_path(expr).unwrap_or_default();
                let short = raw.rsplit('.').next().unwrap_or(&raw);
                let found = tables
                    .get(&raw)
                    .map(|s| (raw.as_str(), s))
                    .or_else(|| tables.get(short).map(|s| (short, s)));
                if let Some((table_key, schema)) = found {
                    let ident = sanitize_ident(table_key);
                    if !ident_to_table.contains_key(&ident) {
                        let arrow = table_to_arrow_schema(schema, records);
                        reg.push((ident.clone(), Arc::new(EmptyTable::new(Arc::new(arrow)))));
                        ident_to_table.insert(ident.clone(), table_key.to_owned());
                    }
                    sql.push_str(&ident);
                } else {
                    sql.push_str(short);
                }
            }
        }
    }
    let sql = substitute_sql_params(&sql, params, vars);
    let ctx = shared_plan_ctx().lock().unwrap();
    for (ident, tbl) in &reg {
        let _ = ctx.register_table(ident, tbl.clone());
    }
    let res = block_on(ctx.state().create_logical_plan(&sql)).map_err(|e| e.to_string());
    for (ident, _) in &reg {
        let _ = ctx.deregister_table(ident);
    }
    Ok((res?, ident_to_table))
}

fn collect_plan_aliases(
    plan: &LogicalPlan,
    ident_to_table: &HashMap<String, String>,
    out: &mut HashMap<String, String>,
) {
    match plan {
        LogicalPlan::TableScan(ts) => {
            let t = ts.table_name.table();
            if let Some(real) = ident_to_table.get(t) {
                out.insert(t.to_owned(), real.clone());
            }
        }
        LogicalPlan::SubqueryAlias(sa) => {
            let alias = sa.alias.table().to_owned();
            if let LogicalPlan::TableScan(ts) = sa.input.as_ref()
                && let Some(real) = ident_to_table.get(ts.table_name.table())
            {
                out.insert(alias, real.clone());
            }
            collect_plan_aliases(&sa.input, ident_to_table, out);
        }
        other => {
            for input in other.inputs() {
                collect_plan_aliases(input, ident_to_table, out);
            }
        }
    }
}

fn find_top_projection(plan: &LogicalPlan) -> Option<&lance::deps::datafusion::logical_expr::Projection> {
    match plan {
        LogicalPlan::Projection(p) => Some(p),
        LogicalPlan::Sort(s) => find_top_projection(&s.input),
        LogicalPlan::Limit(l) => find_top_projection(&l.input),
        LogicalPlan::Distinct(d) => find_top_projection(d.input()),
        LogicalPlan::Filter(f) => find_top_projection(&f.input),
        _ => None,
    }
}

fn sanitize_ident(s: &str) -> String {
    let clean: String =
        s.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).collect();
    if clean.is_empty() { "_t".into() } else { clean }
}

fn substitute_sql_params(sql: &str, params: &[Arg], vars: &BTreeMap<String, Expr>) -> String {
    let map: HashMap<&str, String> =
        params.iter().filter_map(|a| Some((a.name.as_deref()?, sql_param_literal(&a.value, vars)))).collect();
    if map.is_empty() {
        return sql.to_string();
    }
    let (bytes, mut out, mut i) = (sql.as_bytes(), String::with_capacity(sql.len()), 0);
    while i < bytes.len() {
        let start = i;
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i += 1;
                while i < bytes.len() {
                    let hit = bytes[i] == q;
                    let esc = hit && bytes.get(i + 1) == Some(&q);
                    i += 1 + usize::from(esc);
                    if hit && !esc {
                        break;
                    }
                }
                out.push_str(&sql[start..i]);
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
                out.push_str(&sql[start..i]);
            }
            b':' if bytes.get(i + 1) == Some(&b':') => {
                out.push_str("::");
                i += 2;
            }
            b':' if bytes.get(i + 1).is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_') => {
                i += 2;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                out.push_str(map.get(&sql[start + 1..i]).map_or(&sql[start..i], String::as_str));
            }
            _ => {
                let ch = sql[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    out
}

fn sql_param_literal(value: &Expr, vars: &BTreeMap<String, Expr>) -> String {
    match value {
        Expr::Ident(name, _) => vars.get(name).map_or_else(|| "0".into(), |v| sql_param_literal(v, vars)),
        Expr::Lit(Lit::Int(n), _) => n.to_string(),
        Expr::Lit(Lit::Float(f), _) => format!("{f:?}"),
        Expr::Lit(Lit::Bool(b), _) => {
            if *b {
                "true".into()
            } else {
                "false".into()
            }
        }
        Expr::Lit(Lit::Str(s), _) => format!("'{}'", s.replace('\'', "''")),
        Expr::List(xs, _) => {
            let elems: Vec<String> = xs
                .iter()
                .map(|x| match x {
                    Expr::Ident(name, _) => {
                        vars.get(name).map_or_else(|| "''".into(), |v| sql_param_literal(v, vars))
                    }
                    Expr::Lit(Lit::Str(s), _) => format!("'{}'", s.replace('\'', "''")),
                    Expr::Lit(Lit::Int(n), _) => n.to_string(),
                    Expr::Lit(Lit::Float(f), _) => format!("{f:?}"),
                    Expr::Lit(Lit::Bool(b), _) => {
                        if *b {
                            "true".into()
                        } else {
                            "false".into()
                        }
                    }
                    _ => "''".into(),
                })
                .collect();
            format!("make_array({})", elems.join(", "))
        }
        _ => "0".into(),
    }
}

#[cfg(test)]
#[path = "tests/sql_types.rs"]
mod tests;
