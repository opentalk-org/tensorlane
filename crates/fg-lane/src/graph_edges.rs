//! Column extraction, tuning metadata, and dataflow edge wiring for `fg/graph`.

use crate::ast::{Expr, FromSource, Item, Pattern, TableBlock, Tier};
use crate::check::{CheckReport, TableSchema};
use crate::graph::{GraphColumn, GraphEdge};
use crate::resolve::Resolved;
use std::collections::{BTreeSet, HashMap};

const SYS_COLS: &[&str] = &["_pos", "_job", "_parent", "_call", "_source"];

pub(crate) fn build_edges(
    resolved: &Resolved,
    report: &CheckReport,
    node_ids: &BTreeSet<String>,
) -> Vec<GraphEdge> {
    let mut edges = Vec::new();
    let mut seen_edges = BTreeSet::new();
    let mut push_edge =
        |from: String, to: String, from_port: Option<String>, to_port: Option<String>, dep_kind: &str| {
            if from == to || !node_ids.contains(&from) || !node_ids.contains(&to) {
                return;
            }
            let key = (from.clone(), to.clone(), from_port.clone(), to_port.clone());
            if seen_edges.insert(key) {
                edges.push(GraphEdge {
                    from,
                    to,
                    from_port,
                    to_port,
                    dep_kind: dep_kind.into(),
                    is_back_edge: false,
                });
            }
        };

    // Wire exact SQL column->column lineage via DataFusion LogicalPlan.
    let mut sql_lineage_pairs: BTreeSet<(String, String)> = BTreeSet::new();
    for item in &resolved.items {
        let Item::Let { pat, value, .. } = item else { continue };
        let Some(dst) = pat_names(pat).into_iter().next() else { continue };
        let mut sql_blocks: Vec<(&[crate::ast::Arg], &[crate::ast::SqlPart])> = Vec::new();
        match value {
            Expr::Sql { params, parts, .. } => sql_blocks.push((params, parts)),
            Expr::TableBlock(tb, _) => {
                for src in &tb.sources {
                    if let Expr::Sql { params, parts, .. } = &src.expr {
                        sql_blocks.push((params, parts));
                    }
                }
            }
            _ => {}
        }
        for (params, parts) in sql_blocks {
            if let Ok(lineage) = crate::sql_types::infer_sql_lineage(
                params,
                parts,
                &report.tables,
                &report.records,
                &resolved.vars.scalars,
            ) {
                for (src_tbl, src_col, dst_col) in lineage {
                    if node_ids.contains(&src_tbl) {
                        sql_lineage_pairs.insert((src_tbl.clone(), dst.clone()));
                        push_edge(
                            src_tbl,
                            dst.clone(),
                            Some(format!("outCol:{src_col}")),
                            Some(format!("inCol:{dst_col}")),
                            "sql",
                        );
                    }
                }
            }
        }
    }

    // Wire dependency edges from `resolved.deps` directly between data nodes and columns.
    for (dst, srcs) in &resolved.deps {
        let Some((dst_node, dst_col)) = split_node_col(dst, node_ids) else { continue };
        let dst_is_view = report.views.contains(dst_node);
        let srcs_with_cols: BTreeSet<&str> = srcs
            .iter()
            .filter_map(|s| split_node_col(s, node_ids))
            .filter_map(|(n, c)| c.map(|_| n))
            .collect();
        for src in srcs {
            let Some((src_node, src_col)) = split_node_col(src, node_ids) else { continue };
            if src_col.is_none() && srcs_with_cols.contains(src_node) {
                continue;
            }
            if dst_col.is_none()
                && src_col.is_none()
                && sql_lineage_pairs.contains(&(src_node.to_owned(), dst_node.to_owned()))
            {
                continue;
            }
            let dep_kind = if dst_is_view { "sql" } else { "ref" };
            push_edge(
                src_node.to_owned(),
                dst_node.to_owned(),
                src_col.map(|c| format!("outCol:{c}")),
                dst_col.map(|c| format!("inCol:{c}")),
                dep_kind,
            );
        }
    }

    // Wire explicit `from table` / `from [...a, ...b]` edges.
    for item in &resolved.items {
        let Item::Let { pat, value: Expr::TableBlock(tb, _), .. } = item else { continue };
        let Some(dst) = pat_names(pat).into_iter().next() else { continue };
        for from_src in &tb.sources {
            if call_head_name(&from_src.expr).is_some() {
                continue;
            }
            for src in from_source_tables(from_src) {
                if node_ids.contains(&src) && !sql_lineage_pairs.contains(&(src.clone(), dst.clone())) {
                    push_edge(src, dst.clone(), None, None, "produces");
                }
            }
        }
    }

    edges
}

pub(crate) fn build_table_columns(
    tb: &TableBlock,
    schema: Option<&TableSchema>,
    _table_tier: Tier,
) -> Vec<GraphColumn> {
    let mut cols = Vec::new();
    let mut seen = BTreeSet::new();

    for f in &tb.fields {
        if !SYS_COLS.contains(&f.name.as_str()) && seen.insert(f.name.clone()) {
            let ty = schema
                .and_then(|s| s.columns.get(&f.name).cloned())
                .or_else(|| Some(crate::plan::fmt_type(&f.ty)));
            cols.push(GraphColumn {
                name: f.name.clone(),
                kind: "field".into(),
                is_computed: false,
                tier: None,
                type_str: ty,
                op_name: None,
                line: f.span.line.saturating_sub(1) as u32,
                col: f.span.col.saturating_sub(1) as u32,
            });
        }
    }

    let computed_names: BTreeSet<String> = tb.columns.iter().flat_map(|c| pat_names(&c.pat)).collect();
    if let Some(s) = schema {
        for (cname, cty) in &s.columns {
            if !SYS_COLS.contains(&cname.as_str())
                && !computed_names.contains(cname)
                && seen.insert(cname.clone())
            {
                cols.push(GraphColumn {
                    name: cname.clone(),
                    kind: "field".into(),
                    is_computed: false,
                    tier: None,
                    type_str: Some(cty.clone()),
                    op_name: s.col_ops.get(cname).cloned(),
                    line: 0,
                    col: 0,
                });
            }
        }
    }

    for c in &tb.columns {
        let op_name = call_head_name(&c.value);
        for cname in pat_names(&c.pat) {
            if !SYS_COLS.contains(&cname.as_str()) && seen.insert(cname.clone()) {
                let ty = schema.and_then(|s| s.columns.get(&cname).cloned());
                let resolved_op =
                    schema.and_then(|s| s.col_ops.get(&cname).cloned()).or_else(|| op_name.clone());
                cols.push(GraphColumn {
                    name: cname,
                    kind: "computed".into(),
                    is_computed: true,
                    tier: Some(tier_sigil(c.tier).into()),
                    type_str: ty,
                    op_name: resolved_op,
                    line: c.span.line.saturating_sub(1) as u32,
                    col: c.span.col.saturating_sub(1) as u32,
                });
            }
        }
    }
    cols
}

pub(crate) fn build_schema_columns(schema: Option<&TableSchema>, line: u32, col: u32) -> Vec<GraphColumn> {
    let Some(s) = schema else { return Vec::new() };
    s.columns
        .iter()
        .filter(|(cname, _)| !SYS_COLS.contains(&cname.as_str()))
        .map(|(cname, cty)| GraphColumn {
            name: cname.clone(),
            kind: "field".into(),
            is_computed: false,
            tier: None,
            type_str: Some(cty.clone()),
            op_name: s.col_ops.get(cname).cloned(),
            line,
            col,
        })
        .collect()
}

fn split_node_col<'a>(key: &'a str, node_ids: &BTreeSet<String>) -> Option<(&'a str, Option<&'a str>)> {
    if node_ids.contains(key) {
        return Some((key, None));
    }
    let mut idx = key.len();
    while let Some(dot) = key[..idx].rfind('.') {
        let prefix = &key[..dot];
        if node_ids.contains(prefix) {
            return Some((prefix, Some(&key[dot + 1..])));
        }
        idx = dot;
    }
    None
}

fn from_source_tables(src: &FromSource) -> Vec<String> {
    match &src.expr {
        Expr::List(list, _) => list.iter().filter_map(expr_ident_path).collect(),
        e => expr_ident_path(e).into_iter().collect(),
    }
}

fn expr_ident_path(e: &Expr) -> Option<String> {
    match e {
        Expr::Spread(inner, _) => expr_ident_path(inner),
        other => crate::plan::expr_path(other),
    }
}

pub(crate) fn call_head_name(e: &Expr) -> Option<String> {
    match e {
        Expr::Call { callee, .. } => expr_ident_path(callee),
        _ => None,
    }
}

pub(crate) fn pat_names(pat: &Pattern) -> Vec<String> {
    pat.bound_names().into_iter().map(str::to_owned).collect()
}

pub(crate) fn tier_sigil(t: Tier) -> &'static str {
    match t {
        Tier::Ephemeral => "=",
        Tier::Cached => "~=",
        Tier::Stored => "$=",
        Tier::DiskCached => "$~=",
    }
}

pub(crate) fn collect_tuning(items: &[Item]) -> HashMap<String, (Vec<String>, u32)> {
    let mut map: HashMap<String, (Vec<String>, u32)> = HashMap::new();
    for item in items {
        let Item::Tune { targets, args, .. } = item else { continue };
        let mut badges = Vec::new();
        let mut conc = 1u32;
        for a in args {
            if let Some(name) = &a.name {
                if name == "concurrency" || name == "workers" {
                    if let Expr::Lit(crate::ast::Lit::Int(n), _) = &a.value {
                        conc = (*n).max(1) as u32;
                    }
                } else if name == "batch"
                    && let Expr::Lit(crate::ast::Lit::Int(n), _) = &a.value
                {
                    badges.push(format!("batch={n}"));
                }
            }
        }
        for t in targets {
            if let Some(p) = expr_ident_path(t) {
                let entry = map.entry(p).or_insert_with(|| (Vec::new(), 1));
                entry.0.extend(badges.iter().cloned());
                entry.1 = entry.1.max(conc);
            }
        }
    }
    map
}
