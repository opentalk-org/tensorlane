//! Compiler-backed compute graph extraction for VS Code DAG view (`fg/graph`) and tooling.
//!
//! Produces nodes (tables, editable roots, SQL views, ops, actors, values), typed columns (from
//! Python AST + DataFusion SQL inference), column/op/table-level dependency edges, file groups,
//! and source spans directly from `resolve` + `check_partial`.

use crate::ast::{Expr, Item};
use crate::check::{CheckReport, check_partial};
use crate::graph_edges::{
    build_edges, build_schema_columns, build_table_columns, call_head_name, collect_tuning, pat_names,
    tier_sigil,
};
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

    let edges = build_edges(resolved, report, &node_ids);
    let file_groups: Vec<GraphGroup> = file_groups_map.into_values().collect();
    GraphData { nodes, edges, groups: file_groups.clone(), file_groups }
}

#[cfg(test)]
#[path = "tests/graph.rs"]
mod tests;
