//! Static SQL schema inference using DataFusion's logical planner over zero-row Arrow schemas.
//!
//! Every `sql\`...\`` view and `from sql\`...\`` table source is planned against its upstream
//! tables' Arrow schemas so `fg check` and `fg lsp` know exact static column types (zero `any`).

use crate::ast::{Arg, Expr, Lit, SqlPart};
use crate::check::TableSchema;
use crate::plan::expr_path;
use crate::pyast::PyField;
use arrow_schema::{DataType, Field, Fields, Schema};
use futures::executor::block_on;
use lance::deps::datafusion::datasource::empty::EmptyTable;
use lance::deps::datafusion::logical_expr::LogicalPlan;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// Infer the output column types of a `sql\`...\`` expression by planning it with DataFusion
/// against zero-row Arrow schemas of the referenced upstream tables.
pub(crate) fn infer_sql_schema(
    params: &[Arg],
    parts: &[SqlPart],
    tables: &BTreeMap<String, TableSchema>,
    records: &BTreeMap<String, Vec<PyField>>,
    vars: &BTreeMap<String, Expr>,
) -> Result<BTreeMap<String, String>, String> {
    let mut struct_names: HashMap<Vec<String>, String> = HashMap::new();
    for (name, fs) in records {
        if !fs.is_empty() {
            let mut keys: Vec<String> = fs.iter().map(|f| f.name.clone()).collect();
            keys.sort();
            struct_names.entry(keys).or_insert_with(|| name.clone());
        }
    }

    let plan = build_sql_plan(params, parts, tables, records, vars)?.0;
    let mut out = BTreeMap::new();
    for field in plan.schema().fields() {
        let name = field.name().clone();
        let ty = arrow_to_tlane(field.data_type(), field.is_nullable(), &struct_names);
        out.insert(name, ty);
    }
    Ok(out)
}

/// Extract exact column-to-column lineage `(src_table, src_col, dst_col)` from DataFusion's
/// `LogicalPlan` for a `sql\`...\`` expression.
pub(crate) fn infer_sql_lineage(
    params: &[Arg],
    parts: &[SqlPart],
    tables: &BTreeMap<String, TableSchema>,
    records: &BTreeMap<String, Vec<PyField>>,
    vars: &BTreeMap<String, Expr>,
) -> Result<Vec<(String, String, String)>, String> {
    let (plan, ident_to_table) = build_sql_plan(params, parts, tables, records, vars)?;
    let mut alias_to_table = HashMap::<String, String>::new();
    collect_plan_aliases(&plan, &ident_to_table, &mut alias_to_table);
    let mut agg_cols = HashMap::<String, Vec<(String, String)>>::new();
    collect_aggregate_lineage(&plan, &alias_to_table, &ident_to_table, &mut agg_cols);

    let mut edges = BTreeSet::new();
    if let Some(proj) = find_top_projection(&plan) {
        for (field, expr) in proj.schema.fields().iter().zip(&proj.expr) {
            let dst_col = field.name();
            for col in expr.column_refs() {
                if let Some(mapped) = agg_cols.get(&col.name) {
                    for (st, sc) in mapped {
                        edges.insert((st.clone(), sc.clone(), dst_col.clone()));
                    }
                    continue;
                }
                if let Some((st, sc)) = resolve_col_ref(col, &alias_to_table, &ident_to_table) {
                    edges.insert((st, sc, dst_col.clone()));
                }
            }
        }
    }
    Ok(edges.into_iter().collect())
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

fn build_sql_plan(
    params: &[Arg],
    parts: &[SqlPart],
    tables: &BTreeMap<String, TableSchema>,
    records: &BTreeMap<String, Vec<PyField>>,
    vars: &BTreeMap<String, Expr>,
) -> Result<(LogicalPlan, HashMap<String, String>), String> {
    let ctx = SessionContext::new();
    let mut sql = String::new();
    let mut ident_to_table = HashMap::<String, String>::new();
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
                        let _ = ctx.register_table(&ident, Arc::new(EmptyTable::new(Arc::new(arrow))));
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
    let plan = block_on(ctx.state().create_logical_plan(&sql)).map_err(|e| e.to_string())?;
    Ok((plan, ident_to_table))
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

fn table_to_arrow_schema(ts: &TableSchema, records: &BTreeMap<String, Vec<PyField>>) -> Schema {
    let mut fields = Vec::with_capacity(ts.columns.len());
    for (col, ty) in &ts.columns {
        let (dt, nullable) = tlane_to_arrow(ty, records, 0);
        fields.push(Field::new(col, dt, nullable));
    }
    if fields.is_empty() {
        fields.push(Field::new("_id", DataType::Utf8, false));
    }
    Schema::new(fields)
}

fn tlane_to_arrow(ty: &str, records: &BTreeMap<String, Vec<PyField>>, depth: usize) -> (DataType, bool) {
    let raw = ty.trim().trim_matches('"').trim_matches('\'');
    let (inner, nullable) = strip_optional(raw);
    if depth > 4 {
        return (DataType::Utf8, true);
    }
    match inner {
        "str" | "json" => (DataType::Utf8, nullable),
        "int" => (DataType::Int64, nullable),
        "float" => (DataType::Float64, nullable),
        "bool" => (DataType::Boolean, nullable),
        "bytes" | "blob" | "Path" | "pathlib.Path" => (DataType::Binary, nullable),
        "timestamp" => (DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None), nullable),
        "date" => (DataType::Date32, nullable),
        _ => {
            if let Some(elem) = strip_generic_ci(inner, "list") {
                let (edt, enull) = tlane_to_arrow(elem, records, depth + 1);
                return (DataType::List(Arc::new(Field::new("item", edt, enull))), nullable);
            }
            if let Some(kv) = strip_generic_ci(inner, "dict")
                && let [k, v] = crate::dag::split_top(kv, ',').as_slice()
            {
                let (kdt, _) = tlane_to_arrow(k, records, depth + 1);
                let (vdt, vnull) = tlane_to_arrow(v, records, depth + 1);
                let entries = Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("keys", kdt, false),
                        Field::new("values", vdt, vnull),
                    ])),
                    false,
                );
                return (DataType::Map(Arc::new(entries), false), nullable);
            }
            if let Some(fs) = records.get(inner)
                && !fs.is_empty()
            {
                let sub: Vec<Field> = fs
                    .iter()
                    .map(|f| {
                        let (fdt, fnull) = tlane_to_arrow(&f.annotation, records, depth + 1);
                        Field::new(&f.name, fdt, fnull)
                    })
                    .collect();
                return (DataType::Struct(Fields::from(sub)), nullable);
            }
            (DataType::Utf8, true)
        }
    }
}

fn strip_generic_ci<'a>(ty: &'a str, name: &str) -> Option<&'a str> {
    let rest = ty.strip_suffix(']')?;
    let (head, inner) = rest.split_once('[')?;
    head.trim().eq_ignore_ascii_case(name).then_some(inner)
}

fn strip_optional(ty: &str) -> (&str, bool) {
    let t = ty.trim();
    if let Some(inner) = t.strip_prefix("NotRequired[").and_then(|s| s.strip_suffix(']')) {
        return (strip_optional(inner).0, true);
    }
    if let Some(inner) = t.strip_suffix('?') {
        return (inner.trim(), true);
    }
    if let Some(inner) = t.strip_prefix("Optional[").and_then(|s| s.strip_suffix(']')) {
        return (inner.trim(), true);
    }
    if t.contains('|') {
        let parts: Vec<&str> = t.split('|').map(str::trim).collect();
        let has_none = parts.contains(&"None");
        let non_none: Vec<&str> = parts.into_iter().filter(|p| *p != "None").collect();
        if has_none && non_none.len() == 1 {
            return (non_none[0], true);
        }
    }
    (t, false)
}

fn arrow_to_tlane(dt: &DataType, nullable: bool, struct_names: &HashMap<Vec<String>, String>) -> String {
    let base = match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "str".into(),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => "int".into(),
        DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => "float".into(),
        DataType::Boolean => "bool".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "bytes".into(),
        DataType::Timestamp(_, _) => "timestamp".into(),
        DataType::Date32 | DataType::Date64 => "date".into(),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            format!("list[{}]", arrow_to_tlane(f.data_type(), f.is_nullable(), struct_names))
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(fs) = entries.data_type()
                && fs.len() == 2
            {
                let kt = arrow_to_tlane(fs[0].data_type(), false, struct_names);
                let vt = arrow_to_tlane(fs[1].data_type(), fs[1].is_nullable(), struct_names);
                format!("dict[{kt}, {vt}]")
            } else {
                "dict".into()
            }
        }
        DataType::Struct(fs) => {
            let mut keys: Vec<String> = fs.iter().map(|f| f.name().clone()).collect();
            keys.sort();
            struct_names.get(&keys).cloned().unwrap_or_else(|| "struct".into())
        }
        DataType::Null => "None".into(),
        _ => "str".into(),
    };
    if nullable && base != "None" && !base.ends_with('?') { format!("{base}?") } else { base }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::Span;

    fn int_arg(name: &str, v: i64) -> Arg {
        Arg { name: Some(name.into()), value: Expr::Lit(Lit::Int(v), Span::default()), span: Span::default() }
    }

    #[test]
    fn substitute_sql_params_respects_tokens_literals_comments_and_boundaries() {
        let params = vec![int_arg("seed", 42)];
        let sql = "SELECT '', :seed, 'literal :seed', 'it''s :seed', \":seed\", :seed_offset, x::seed -- :seed\n/* :seed */ FROM t WHERE k = :seed";
        let vars = BTreeMap::new();
        let got = substitute_sql_params(sql, &params, &vars);
        let want = "SELECT '', 42, 'literal :seed', 'it''s :seed', \":seed\", :seed_offset, x::seed -- :seed\n/* :seed */ FROM t WHERE k = 42";
        assert_eq!(got, want);

        let both = vec![int_arg("seed", 42), int_arg("seed_offset", 7)];
        assert_eq!(substitute_sql_params("SELECT :seed + :seed_offset", &both, &vars), "SELECT 42 + 7");
    }

    #[test]
    fn sql_types_fidelity_and_tvar_params() {
        let recs = BTreeMap::new();
        assert_eq!(
            tlane_to_arrow("timestamp", &recs, 0),
            (DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None), false)
        );
        assert_eq!(tlane_to_arrow("date", &recs, 0), (DataType::Date32, false));
        assert_eq!(strip_optional("NotRequired[str]"), ("str", true));
        assert_eq!(strip_optional("NotRequired[int | None]"), ("int", true));
        assert!(matches!(tlane_to_arrow("List[str]", &recs, 0).0, DataType::List(_)));
        assert!(matches!(tlane_to_arrow("Dict[str, int]", &recs, 0).0, DataType::Map(_, false)));

        let sn = HashMap::new();
        assert_eq!(
            arrow_to_tlane(&DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None), false, &sn),
            "timestamp"
        );
        assert_eq!(arrow_to_tlane(&DataType::Date32, false, &sn), "date");
        assert_eq!(arrow_to_tlane(&DataType::Date64, true, &sn), "date?");
        assert_eq!(arrow_to_tlane(&DataType::Decimal128(10, 2), false, &sn), "float");

        let vars = BTreeMap::from([("min_score".to_string(), Expr::Lit(Lit::Float(0.75), Span::default()))]);
        let params = vec![Arg {
            name: Some("thresh".into()),
            value: Expr::Ident("min_score".into(), Span::default()),
            span: Span::default(),
        }];
        assert_eq!(
            substitute_sql_params("SELECT * FROM t WHERE s >= :thresh", &params, &vars),
            "SELECT * FROM t WHERE s >= 0.75"
        );
    }
}
