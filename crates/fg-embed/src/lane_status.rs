//! Store-backed Code <-> Store drift status (`fg status`) and root-cause explanation (`fg explain`).

use crate::Client;
use crate::lane_seed::load_tvar_files;
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_schema::DataType;
use fg_lane::status::sql_view_key;
use fg_lane::{
    ExplainReport, Lowered, PlanReport, Resolved, StatusReport, StoreTableInfo, TableStatusEntry,
    build_explain_report, build_status_report, plan_diff,
};
use fg_model::ids::Key;
use fg_model::record::TableKind;
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

pub async fn status_file_with_vars(
    client: &Client,
    path: &Path,
    var_files: &[PathBuf],
    store_uri: &str,
    project: &str,
) -> Result<StatusReport> {
    let (resolved, lowered) = resolve_and_lower(path, var_files, Some(project))?;
    let (store_tables, plan) = query_store_and_plan(client, &lowered, store_uri).await?;
    Ok(build_status_report(
        &resolved,
        &lowered,
        &plan,
        &store_tables,
        &path.display().to_string(),
        store_uri,
        project,
    ))
}

pub async fn explain_file_with_vars(
    client: &Client,
    path: &Path,
    target: &str,
    var_files: &[PathBuf],
    store_uri: &str,
    project: &str,
) -> Result<ExplainReport> {
    let (resolved, lowered) = resolve_and_lower(path, var_files, Some(project))?;
    let (store_tables, plan) = query_store_and_plan(client, &lowered, store_uri).await?;
    Ok(build_explain_report(&resolved, &lowered, &plan, &store_tables, target, store_uri, project))
}

fn resolve_and_lower(
    path: &Path,
    var_files: &[PathBuf],
    project: Option<&str>,
) -> Result<(Resolved, Lowered)> {
    let mut resolved = fg_lane::load_project(path).map_err(|e| Error::Invalid(e.to_string()))?;
    let extra = load_tvar_files(var_files)?;
    resolved.vars.merge(extra.clone());
    let report = fg_lane::check(&resolved, false)
        .map_err(|ds| Error::Invalid(ds.into_iter().map(|d| d.message).collect::<Vec<_>>().join("; ")))?;
    let lowered = fg_lane::lower_with_project(&resolved, &report, &extra, project);
    Ok((resolved, lowered))
}

async fn query_store_and_plan(
    client: &Client,
    lowered: &Lowered,
    store_uri: &str,
) -> Result<(Vec<StoreTableInfo>, PlanReport)> {
    let mut store_tables = Vec::new();
    if let Ok(batches) = client.sql("SELECT name, kind, rows FROM fg.tables").await {
        for b in &batches {
            let names = b.column(0).as_string::<i32>();
            let kinds = b.column(1).as_string::<i32>();
            for i in 0..b.num_rows() {
                if !names.is_null(i) {
                    store_tables.push(StoreTableInfo {
                        name: names.value(i).to_owned(),
                        kind: if kinds.is_null(i) { "table".into() } else { kinds.value(i).to_owned() },
                        rows: read_opt_i64(b.column(2).as_ref(), i),
                        ..Default::default()
                    });
                }
            }
        }
    }
    let mut stored_recipes = load_stored_view_keys(store_uri).await;
    if let Ok(batches) = client.sql("SELECT table_name, column_name, key FROM fg.recipes").await {
        for b in &batches {
            let (ts, cs, ks) = (
                b.column(0).as_string::<i32>(),
                b.column(1).as_string::<i32>(),
                b.column(2).as_string::<i32>(),
            );
            for i in 0..b.num_rows() {
                if !ts.is_null(i)
                    && !ks.is_null(i)
                    && let Ok(k) = ks.value(i).parse::<Key>()
                {
                    stored_recipes.push((ts.value(i).to_owned(), cs.value(i).to_owned(), k));
                }
            }
        }
    }
    let plan = plan_diff(lowered, None, &[], &stored_recipes);
    Ok((store_tables, plan))
}

pub(crate) async fn load_stored_view_keys(store_uri: &str) -> Vec<(String, String, Key)> {
    let cat_path = if let Some(p) = store_uri.strip_prefix("file://") {
        Path::new(p).join("_catalog/catalog.sqlite")
    } else if !store_uri.contains("://") {
        Path::new(store_uri).join("_catalog/catalog.sqlite")
    } else {
        return vec![];
    };
    let Ok(cat) = fg_store::catalog::Catalog::open(&cat_path.display().to_string()).await else {
        return vec![];
    };
    let Ok(tables) = cat.tables().await else { return vec![] };
    tables
        .into_iter()
        .filter(|t| t.kind == TableKind::View && t.dropped.is_none())
        .filter_map(|t| {
            let v: serde_json::Value = serde_json::from_str(t.definition.as_deref()?).ok()?;
            let sql = v.get("sql")?.as_str()?;
            let params = v.get("params").and_then(|s| s.as_str()).unwrap_or("{}");
            Some((t.name, String::new(), sql_view_key(sql, params)))
        })
        .collect()
}

fn read_opt_i64(col: &dyn Array, row: usize) -> Option<i64> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::UInt64 => col.as_primitive_opt::<UInt64Type>().map(|a| a.value(row) as i64),
        DataType::Int64 => col.as_primitive_opt::<Int64Type>().map(|a| a.value(row)),
        _ => None,
    }
}

pub fn format_status_report(r: &StatusReport) -> String {
    let mut out = format!("Project: {}  Store: {} ({})\n", r.project, r.store, r.store_kind);
    let mut show = |label: &str, items: &[TableStatusEntry]| {
        if items.is_empty() {
            return;
        }
        let _ = writeln!(out, "{label} ({}):", items.len());
        for e in items {
            let _ = writeln!(out, "  {} [{}] {}", e.name, e.kind, e.reason.as_deref().unwrap_or("ok"));
        }
    };
    show("In sync", &r.in_sync);
    show("Stale", &r.stale);
    show("Not run", &r.not_run);
    show("Orphans", &r.orphans);
    out
}

pub fn format_explain_report(r: &ExplainReport) -> String {
    let mut out = format!("Target: {} ({:?})\n", r.target, r.bucket);
    for c in &r.root_causes {
        let _ = writeln!(out, "  - {} [{}]: {}", c.node, c.status, c.reason);
    }
    out
}

pub async fn check_overwrite_guards(
    client: &Client,
    lowered: &fg_lane::Lowered,
    replace: &[String],
    refresh: &[String],
) -> Result<()> {
    let Some(cat) = client.catalog() else { return Ok(()) };
    let existing: BTreeMap<String, TableKind> =
        cat.tables().await?.into_iter().map(|t| (t.name, t.kind)).collect();
    let allowed: BTreeSet<String> = replace
        .iter()
        .chain(refresh)
        .flat_map(|n| [n.clone(), lowered.table_names.get(n).cloned().unwrap_or_else(|| n.clone())])
        .collect();
    for t in &lowered.tables {
        if !allowed.contains(&t.name)
            && let Some(&k) = existing.get(&t.name)
            && k != TableKind::Editable
        {
            return Err(Error::Invalid(format!(
                "refusing to overwrite '{}' (use --replace/--refresh)",
                t.name
            )));
        }
    }
    Ok(())
}
