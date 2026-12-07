//! Compiler-backed compute graph extraction for VS Code DAG view (`fg/graph`) and tooling.
//!
//! Produces nodes (tables, editable roots, SQL views, ops, actors, values), typed columns (from
//! Python AST + DataFusion SQL inference), column/op/table-level dependency edges, file groups,
//! and source spans directly from `resolve` + `check_partial`.

use crate::ast::{Expr, FromSource, Item, Pattern, Tier};
use crate::check::{CheckReport, check_partial};
use crate::names::BindingOrigin;
use crate::resolve::{Resolved, load_project_with_overrides};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphData {
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
    pub file_groups: Vec<GraphGroup>,
    pub groups: Vec<GraphGroup>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphGroup {
    pub id: String,
    pub label: String,
    pub kind: String,
    pub parent_group_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphNode {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub tier: String,
    pub is_editable_root: bool,
    pub parent_table: Option<String>,
    pub table: Option<String>,
    pub target_column: Option<String>,
    pub columns: Vec<GraphColumn>,
    pub ops: Vec<String>,
    pub tuning_badges: Vec<String>,
    pub concurrency: u32,
    pub line: u32,
    pub col: u32,
    pub source_file: String,
    pub module_name: String,
    pub file_group_id: Option<String>,
    pub file_group_label: Option<String>,
    pub group_id: Option<String>,
    pub group_label: Option<String>,
    pub parent_group_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphColumn {
    pub name: String,
    pub kind: String,
    pub is_computed: bool,
    pub tier: Option<String>,
    pub type_str: Option<String>,
    pub op_name: Option<String>,
    pub line: u32,
    pub col: u32,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphEdge {
    pub from: String,
    pub to: String,
    pub from_port: Option<String>,
    pub to_port: Option<String>,
    pub dep_kind: String,
    pub is_back_edge: bool,
}

/// Build the full compiler-backed graph for `entry`, using unsaved editor `overrides` if any.
pub fn build_graph(entry: &Path, overrides: &HashMap<PathBuf, String>) -> Result<GraphData, String> {
    let resolved = load_project_with_overrides(entry, overrides).map_err(|e| e.to_string())?;
    let (report, _) = check_partial(&resolved, false);
    Ok(from_resolved(&resolved, &report))
}

/// Convert a resolved + checked project into [`GraphData`].
pub fn from_resolved(resolved: &Resolved, report: &CheckReport) -> GraphData {
    let origin_map: HashMap<&str, &BindingOrigin> =
        resolved.origins.iter().map(|(k, v)| (k.as_str(), v)).collect();
    let tune_map = collect_tuning(&resolved.items);

    let mut distinct_files = BTreeSet::new();
    for item in &resolved.items {
        let names = match item {
            Item::Let { pat, .. } => pat_names(pat),
            Item::ActorDecl { name, .. } => vec![name.clone()],
            _ => continue,
        };
        for name in names {
            if let Some(orig) = origin_map.get(name.as_str()) {
                distinct_files.insert(orig.file.clone());
            }
        }
    }
    let multi_file = distinct_files.len() > 1;
    let mut file_groups_map: BTreeMap<String, GraphGroup> = BTreeMap::new();
    let mut nodes = Vec::new();
    let mut node_ids = BTreeSet::new();

    let mut make_group = |orig: Option<&BindingOrigin>| -> (String, String, Option<String>, Option<String>) {
        let source_file = orig.map(|o| o.file.display().to_string()).unwrap_or_default();
        let file_label = orig
            .and_then(|o| o.file.file_name().and_then(|s| s.to_str()))
            .map(str::to_owned)
            .unwrap_or_else(|| orig.map(|o| o.namespace.clone()).unwrap_or_else(|| "main".to_owned()));
        if multi_file && !source_file.is_empty() {
            let gid = format!("file:{source_file}");
            file_groups_map.entry(gid.clone()).or_insert_with(|| GraphGroup {
                id: gid.clone(),
                label: file_label.clone(),
                kind: "file".into(),
                parent_group_id: None,
            });
            (source_file, file_label.clone(), Some(gid), Some(file_label))
        } else {
            (source_file, file_label, None, None)
        }
    };

    // 1. Emit declared `actor bar = Bar()` nodes (ops live on their table columns / value nodes).
    for item in &resolved.items {
        let Item::ActorDecl { name, value, span } = item else { continue };
        if !node_ids.insert(name.clone()) {
            continue;
        }
        let orig = origin_map.get(name.as_str()).copied();
        let (source_file, module_name, file_group_id, file_group_label) = make_group(orig);
        let display_name = orig.map(|o| o.raw_name.clone()).unwrap_or_else(|| name.clone());
        let op_cls = call_head_name(value).unwrap_or_else(|| display_name.clone());
        let (tuning_badges, concurrency) =
            tune_map.get(name).or_else(|| tune_map.get(&op_cls)).cloned().unwrap_or_else(|| (Vec::new(), 1));
        nodes.push(GraphNode {
            id: name.clone(),
            name: display_name,
            kind: "actor".into(),
            tier: "=".into(),
            is_editable_root: false,
            parent_table: None,
            table: None,
            target_column: None,
            columns: Vec::new(),
            ops: vec![op_cls],
            tuning_badges,
            concurrency,
            line: orig.map(|o| o.span.line).unwrap_or(span.line).saturating_sub(1) as u32,
            col: orig.map(|o| o.span.col).unwrap_or(span.col).saturating_sub(1) as u32,
            source_file,
            module_name,
            file_group_id,
            file_group_label,
            group_id: None,
            group_label: None,
            parent_group_id: None,
        });
    }

    // 2. Emit `let` nodes (tables, editable roots, SQL views, values) matching the code 1-to-1.
    for item in &resolved.items {
        let Item::Let { pat, tier, value, span } = item else { continue };
        for name in pat_names(pat) {
            if !node_ids.insert(name.clone()) {
                continue;
            }
            let orig = origin_map.get(name.as_str()).copied();
            let (source_file, module_name, file_group_id, file_group_label) = make_group(orig);
            let display_name = if name.contains('.') {
                let parts: Vec<&str> = name.split('.').collect();
                parts[parts.len().saturating_sub(2)..].join(".")
            } else {
                orig.map(|o| o.raw_name.clone()).unwrap_or_else(|| name.clone())
            };
            let line = orig.map(|o| o.span.line).unwrap_or(span.line).saturating_sub(1) as u32;
            let col = orig.map(|o| o.span.col).unwrap_or(span.col).saturating_sub(1) as u32;
            let schema = report.tables.get(&name);

            let (kind, is_editable_root, columns, ops) = match value {
                Expr::TableBlock(tb, _) => {
                    let is_edit = schema
                        .map(|s| s.is_editable_root)
                        .unwrap_or(tb.sources.is_empty() && tb.columns.is_empty());
                    let cols = build_table_columns(tb, schema, *tier);
                    let ops: Vec<String> = cols.iter().filter_map(|c| c.op_name.clone()).collect();
                    (if is_edit { "editable" } else { "table" }, is_edit, cols, ops)
                }
                Expr::Sql { .. } => ("view", false, build_schema_columns(schema, line, col), Vec::new()),
                _ if report.actors.contains(&name) => ("actor", false, Vec::new(), Vec::new()),
                _ => {
                    let cols = build_schema_columns(schema, line, col);
                    if !cols.is_empty() {
                        ("table", false, cols, Vec::new())
                    } else {
                        ("value", false, Vec::new(), call_head_name(value).into_iter().collect())
                    }
                }
            };
            let (tuning_badges, concurrency) =
                tune_map.get(&name).cloned().unwrap_or_else(|| (Vec::new(), 1));
            nodes.push(GraphNode {
                id: name.clone(),
                name: display_name,
                kind: kind.into(),
                tier: tier_sigil(*tier).into(),
                is_editable_root,
                parent_table: None,
                table: None,
                target_column: None,
                columns,
                ops,
                tuning_badges,
                concurrency,
                line,
                col,
                source_file,
                module_name,
                file_group_id,
                file_group_label,
                group_id: None,
                group_label: None,
                parent_group_id: None,
            });
        }
    }

    // 3. Build deduplicated dataflow edges directly between nodes & columns.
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
        let Some((dst_node, dst_col)) = split_node_col(dst, &node_ids) else { continue };
        let dst_is_view = report.views.contains(dst_node);
        let srcs_with_cols: BTreeSet<&str> = srcs
            .iter()
            .filter_map(|s| split_node_col(s, &node_ids))
            .filter_map(|(n, c)| c.map(|_| n))
            .collect();
        for src in srcs {
            let Some((src_node, src_col)) = split_node_col(src, &node_ids) else { continue };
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

    let file_groups: Vec<GraphGroup> = file_groups_map.into_values().collect();
    GraphData { nodes, edges, groups: file_groups.clone(), file_groups }
}

const SYS_COLS: &[&str] = &["_pos", "_job", "_parent", "_call", "_source"];

fn build_table_columns(
    tb: &crate::ast::TableBlock,
    schema: Option<&crate::check::TableSchema>,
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

fn build_schema_columns(schema: Option<&crate::check::TableSchema>, line: u32, col: u32) -> Vec<GraphColumn> {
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

fn call_head_name(e: &Expr) -> Option<String> {
    match e {
        Expr::Call { callee, .. } => expr_ident_path(callee),
        _ => None,
    }
}

fn pat_names(pat: &Pattern) -> Vec<String> {
    pat.bound_names().into_iter().map(str::to_owned).collect()
}

fn tier_sigil(t: Tier) -> &'static str {
    match t {
        Tier::Ephemeral => "=",
        Tier::Cached => "~=",
        Tier::Stored => "$=",
        Tier::DiskCached => "$~=",
    }
}

fn collect_tuning(items: &[Item]) -> HashMap<String, (Vec<String>, u32)> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;
    use crate::resolve::resolve_file;

    #[test]
    fn builds_typed_nodes_ops_and_edges_from_resolved_ast() {
        let src = r#"
from python("ops.py") import Scorer, score_fn
op scorer = Scorer()

let raw $= {
    _id: str
    text: str
}

let filtered = sql`
    SELECT _id, text FROM ${raw} WHERE text <> ''
`

let scored $= {
    from filtered
    s1 $= scorer(scored.text)
    s2 $= score_fn(scored.s1)
}
"#;
        let resolved = resolve_file(parse(src).unwrap()).unwrap();
        let (report, _) = check_partial(&resolved, false);
        let g = from_resolved(&resolved, &report);
        assert!(g.nodes.iter().all(|n| n.kind != "op"), "computed columns stay inside their tables");
        let scored = g.nodes.iter().find(|n| n.id == "scored").expect("scored table");
        assert!(
            scored
                .columns
                .iter()
                .any(|c| c.name == "s1" && c.is_computed && c.op_name.as_deref() == Some("scorer"))
        );
        assert!(
            scored
                .columns
                .iter()
                .any(|c| c.name == "s2" && c.is_computed && c.op_name.as_deref() == Some("score_fn"))
        );
        assert!(g.edges.iter().any(|e| e.from == "raw"
            && e.from_port.as_deref() == Some("outCol:text")
            && e.to == "filtered"
            && e.to_port.as_deref() == Some("inCol:text")));
        assert!(g.edges.iter().any(|e| e.from == "filtered" && e.to == "scored"));
    }
}
