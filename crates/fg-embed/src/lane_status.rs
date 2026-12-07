//! Store-backed Code <-> Store drift status (`fg status <file>`) and root-cause explanation (`fg explain`).

use crate::Client;
use crate::lane_seed::{batches_to_json, load_tvar_files};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use fg_lane::status::sql_view_key;
use fg_lane::{
    DriftBucket, ExplainReport, Lowered, PlanReport, Resolved, StatusReport, StoreTableInfo, TableStatusEntry,
    build_explain_report, build_status_report, plan_diff,
};
use fg_model::ids::Key;
use fg_model::record::TableKind;
use fg_model::{Error, Result};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

/// Compute a Code <-> Store drift status report for a `.tlane`/`.trun` manifest against `client`.
pub async fn status_file_with_vars(
    client: &Client,
    path: &Path,
    var_files: &[PathBuf],
    store_uri: &str,
    project: &str,
) -> Result<StatusReport> {
    let (resolved, lowered) = resolve_and_lower(path, var_files, Some(project))?;
    let (store_tables, plan) = query_store_and_plan(client, &lowered, store_uri).await?;
    let manifest = path.display().to_string();
    Ok(build_status_report(&resolved, &lowered, &plan, &store_tables, &manifest, store_uri, project))
}

/// Compute an upstream root-cause explanation for `target` in a `.tlane`/`.trun` manifest.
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
    let resolved_target = lowered.table_names.get(target).map(String::as_str).unwrap_or(target);
    Ok(build_explain_report(&resolved, &lowered, &plan, &store_tables, resolved_target, store_uri, project))
}

fn resolve_and_lower(
    path: &Path,
    var_files: &[PathBuf],
    project: Option<&str>,
) -> Result<(Resolved, Lowered)> {
    let mut resolved = fg_lane::load_project(path).map_err(|e| Error::Invalid(e.to_string()))?;
    let extra = load_tvar_files(var_files)?;
    resolved.vars.merge(extra.clone());
    let report = fg_lane::check(&resolved, false).map_err(|diags| {
        let lines: Vec<_> =
            diags.into_iter().map(|d| format!("{}..{}: {}", d.span.start, d.span.end, d.message)).collect();
        Error::Invalid(lines.join("\n"))
    })?;
    let lowered = fg_lane::lower_with_project(&resolved, &report, &extra, project);
    Ok((resolved, lowered))
}

async fn query_store_and_plan(
    client: &Client,
    lowered: &Lowered,
    store_uri: &str,
) -> Result<(Vec<StoreTableInfo>, PlanReport)> {
    let ops_batches = client.sql("SELECT name, op_key FROM fg.ops WHERE current = true").await?;
    let rec_batches =
        client.sql("SELECT table_name, column, op_key FROM fg.recipes WHERE current = true").await?;
    let mut stored_ops = Vec::new();
    let collect_ops = |batches: &[RecordBatch], out: &mut Vec<(String, Key)>| {
        for b in batches {
            let (names, keys) = (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>());
            for i in 0..b.num_rows() {
                if !names.is_null(i)
                    && !keys.is_null(i)
                    && let Ok(k) = keys.value(i).parse::<Key>()
                {
                    out.push((names.value(i).to_owned(), k));
                }
            }
        }
    };
    if let Ok(calls) = client
        .sql("SELECT op, op_key FROM fg.calls WHERE status IN ('succeeded', 'cached') ORDER BY finished")
        .await
    {
        collect_ops(&calls, &mut stored_ops);
    }
    collect_ops(&ops_batches, &mut stored_ops);

    let mut stored_recipes = Vec::new();
    for b in &rec_batches {
        let (tbls, cols, keys) =
            (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>(), b.column(2).as_string::<i32>());
        for i in 0..b.num_rows() {
            if !tbls.is_null(i)
                && !cols.is_null(i)
                && !keys.is_null(i)
                && let Ok(k) = keys.value(i).parse::<Key>()
            {
                stored_recipes.push((tbls.value(i).to_owned(), cols.value(i).to_owned(), k));
            }
        }
    }

    let head_versions = query_head_versions(client).await;
    let job_inputs = query_job_inputs(client).await;

    let mut store_tables = Vec::new();
    if let Ok(tbl_batches) =
        client.sql("SELECT name, kind, rows, bytes, defined_in_job FROM fg.tables").await
    {
        for b in &tbl_batches {
            let names = b.column(0).as_string::<i32>();
            let kinds = b.column(1).as_string::<i32>();
            let jobs = b.column(4).as_string::<i32>();
            for i in 0..b.num_rows() {
                if names.is_null(i) {
                    continue;
                }
                let name = names.value(i).to_owned();
                stored_recipes.push((name.clone(), String::new(), Key::default()));
                let ver_info = head_versions.get(&name);
                let version = ver_info.map(|(v, _)| *v);
                let def_job = (!jobs.is_null(i)).then(|| jobs.value(i).to_owned());
                let job = ver_info.and_then(|(_, j)| j.clone()).or(def_job);
                let input_versions =
                    job.as_deref().and_then(|j| job_inputs.get(j)).cloned().unwrap_or_default();
                store_tables.push(StoreTableInfo {
                    name,
                    kind: if kinds.is_null(i) { "table".into() } else { kinds.value(i).to_owned() },
                    rows: read_opt_i64(b.column(2).as_ref(), i),
                    bytes: read_opt_i64(b.column(3).as_ref(), i),
                    job,
                    version,
                    input_versions,
                });
            }
        }
    }
    stored_recipes.extend(load_stored_view_keys(store_uri).await);
    let plan = plan_diff(lowered, None, &stored_ops, &stored_recipes);
    Ok((store_tables, plan))
}

async fn query_head_versions(client: &Client) -> HashMap<String, (u64, Option<String>)> {
    let mut out: HashMap<String, (u64, Option<String>)> = HashMap::new();
    let Ok(batches) = client.sql("SELECT table_name, version, job FROM fg.versions").await else { return out };
    for b in &batches {
        let names = b.column(0).as_string::<i32>();
        let jobs = b.column(2).as_string::<i32>();
        for i in 0..b.num_rows() {
            if names.is_null(i) { continue; }
            let Some(v) = read_opt_i64(b.column(1).as_ref(), i).and_then(|n| u64::try_from(n).ok()) else { continue };
            let name = names.value(i).to_owned();
            let job = (!jobs.is_null(i)).then(|| jobs.value(i).to_owned());
            match out.get(&name) {
                Some(&(cur, _)) if cur > v => {}
                _ => { out.insert(name, (v, job)); }
            }
        }
    }
    out
}

async fn query_job_inputs(client: &Client) -> HashMap<String, BTreeMap<String, u64>> {
    let mut out = HashMap::new();
    let Ok(batches) = client.sql("SELECT id, inputs FROM fg.jobs WHERE status = 'succeeded'").await else { return out };
    let Ok(rows) = batches_to_json(&batches) else { return out };
    for row in rows {
        let Some(id) = row.get("id").and_then(|v| v.as_str()) else { continue };
        let Some(inputs) = row.get("inputs").and_then(|v| v.as_array()) else { continue };
        let mut map = BTreeMap::new();
        for inp in inputs {
            if let Some(tbl) = inp.get("table").and_then(|v| v.as_str()) {
                let ver = inp.get("version").and_then(|v| v.as_u64()).unwrap_or(0);
                map.insert(tbl.to_owned(), ver);
            }
        }
        if !map.is_empty() {
            out.insert(id.to_owned(), map);
        }
    }
    out
}

/// Load stored SQL view definitions from a local catalog sqlite file and hash each with `sql_view_key`.
pub(crate) async fn load_stored_view_keys(store_uri: &str) -> Vec<(String, String, Key)> {
    let cat_path = if let Some(p) = store_uri.strip_prefix("file://") {
        Path::new(p).join("_catalog/catalog.sqlite")
    } else if !store_uri.contains("://") {
        Path::new(store_uri).join("_catalog/catalog.sqlite")
    } else {
        return vec![];
    };
    if !cat_path.is_file() {
        return vec![];
    }
    let Ok(cat) = fg_store::catalog::Catalog::open(&cat_path.display().to_string()).await else {
        return vec![];
    };
    let Ok(tables) = cat.tables().await else { return vec![] };
    let mut out = Vec::new();
    for t in tables {
        if t.kind != TableKind::View || t.dropped.is_some() { continue; }
        let Some(def) = t.definition.as_deref() else { continue };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(def) else { continue };
        let Some(sql) = v.get("sql").and_then(|s| s.as_str()) else { continue };
        let params = v.get("params").and_then(|s| s.as_str()).unwrap_or("{}");
        out.push((t.name, String::new(), sql_view_key(sql, params)));
    }
    out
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

/// Render a human-readable `fg status <file>` report.
pub fn format_status_report(r: &StatusReport) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Store: {} [{}] · Project: {} · Manifest: {}", r.store, r.store_kind, r.project, r.manifest);
    let _ = writeln!(
        out,
        "Summary: {} in sync, {} stale, {} not run, {} orphan",
        r.in_sync.len(),
        r.stale.len(),
        r.not_run.len(),
        r.orphans.len()
    );
    write_section(&mut out, "IN SYNC", &r.in_sync);
    write_section(&mut out, "STALE", &r.stale);
    write_section(&mut out, "NOT RUN", &r.not_run);
    write_section(&mut out, "ORPHAN", &r.orphans);
    out.trim_end().to_owned()
}

fn clean_reason(s: &str) -> String {
    // Strip internal writer hash suffixes like `table<-_55f0c669f450` -> `table`.
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("<-_") {
        out.push_str(&rest[..i]);
        let after = &rest[i + 3..];
        let hex_len = after.bytes().take_while(|b| b.is_ascii_hexdigit()).count();
        rest = &after[hex_len..];
    }
    out.push_str(rest);
    out.replace("never executed in store", "not run")
        .replace("input table not yet seeded in store", "not seeded")
}

fn write_section(out: &mut String, title: &str, entries: &[TableStatusEntry]) {
    if entries.is_empty() {
        return;
    }
    let _ = writeln!(out, "\n{title} ({}):", entries.len());
    let has_stats = entries.iter().any(|e| e.rows.is_some() || e.bytes.is_some() || e.job.is_some());
    let locs: Vec<String> = entries
        .iter()
        .map(|e| match (&e.source_file, e.line) {
            (Some(f), Some(l)) => format!("{f}:{l}"),
            (Some(f), None) => f.clone(),
            _ => "-".into(),
        })
        .collect();
    let w_name = entries.iter().map(|e| e.name.len()).max().unwrap_or(4);
    let w_kind = entries.iter().map(|e| e.kind.len()).max().unwrap_or(4);
    let w_loc = locs.iter().map(String::len).max().unwrap_or(1);

    for (e, loc) in entries.iter().zip(&locs) {
        let _ = write!(out, "  {:<w_name$}  {:<w_kind$}", e.name, e.kind);
        if has_stats {
            let rows = e.rows.map_or_else(|| "-".into(), |n| format!("{n} rows"));
            let bytes = e.bytes.map_or_else(|| "-".into(), fmt_bytes);
            let job = e.job.as_deref().unwrap_or("-");
            let _ = write!(out, "  {:>10}  {:>8}  {:<10}", rows, bytes, job);
        }
        let _ = write!(out, "  {:<w_loc$}", loc);
        if let Some(reason) = &e.reason {
            let _ = write!(out, "  {}", clean_reason(reason));
        }
        out.push('\n');
    }
}

/// Render a human-readable `fg explain <file>::<target>` report.
pub fn format_explain_report(r: &ExplainReport) -> String {
    let mut out = String::new();
    let bucket = match r.bucket {
        DriftBucket::InSync => "IN SYNC",
        DriftBucket::Stale => "STALE",
        DriftBucket::NotRun => "NOT RUN",
        DriftBucket::Orphan => "ORPHAN",
    };
    let _ = writeln!(out, "Target: {}  [{}]", r.target, bucket);
    let _ = writeln!(out, "Store: {} · Project: {}", r.store, r.project);
    if let Some(f) = &r.source_file {
        match r.line {
            Some(l) => { let _ = writeln!(out, "Defined: {f}:{l}"); }
            None => { let _ = writeln!(out, "Defined: {f}"); }
        }
    }
    if r.rows.is_some() || r.job.is_some() {
        let rows = r.rows.map_or_else(|| "-".into(), |n| format!("{n} rows"));
        let job = r.job.as_deref().unwrap_or("-");
        let _ = writeln!(out, "Store state: {rows} · job {job}");
    }
    if let Some(bk) = &r.build_key {
        let _ = writeln!(out, "Build key: {bk}");
    }
    let _ = writeln!(out, "Upstream: {}/{} cached", r.cached_upstream, r.total_upstream);
    if r.root_causes.is_empty() {
        let _ = writeln!(out, "Root causes: none (target is up to date)");
    } else {
        let _ = writeln!(out, "Root causes ({}):", r.root_causes.len());
        for c in &r.root_causes {
            match &c.op_name {
                Some(op) => { let _ = writeln!(out, "  - {} [{}] (op: {}) -- {}", c.node, c.status, op, c.reason); }
                None => { let _ = writeln!(out, "  - {} [{}] -- {}", c.node, c.status, c.reason); }
            }
        }
    }
    out.trim_end().to_owned()
}

fn fmt_bytes(b: i64) -> String {
    let b = b.max(0) as f64;
    if b >= 1_073_741_824.0 {
        format!("{:.1} GB", b / 1_073_741_824.0)
    } else if b >= 1_048_576.0 {
        format!("{:.1} MB", b / 1_048_576.0)
    } else if b >= 1024.0 {
        format!("{:.1} KB", b / 1024.0)
    } else {
        format!("{:.0} B", b)
    }
}

/// Guard #3: refuse incompatible overwrites unless explicitly listed in `replace` or `refresh`.
pub async fn check_overwrite_guards(
    client: &Client,
    lowered: &fg_lane::Lowered,
    replace: &[String],
    refresh: &[String],
) -> Result<()> {
    let Some(cat) = client.catalog() else { return Ok(()) };
    let existing: BTreeMap<String, fg_model::record::TableKind> =
        cat.tables().await?.into_iter().map(|t| (t.name, t.kind)).collect();
    let allowed: std::collections::BTreeSet<String> = replace
        .iter()
        .chain(refresh.iter())
        .flat_map(|n| [n.clone(), lowered.table_names.get(n).cloned().unwrap_or_else(|| n.clone())])
        .collect();
    let mut code_kinds: BTreeMap<&str, &str> = BTreeMap::new();
    for t in &lowered.tables {
        code_kinds.insert(t.name.as_str(), "root");
    }
    for name in lowered.graph.nodes.keys() {
        match name {
            fg_logic::ir::Name::View(v) if !v.starts_with('_') => { code_kinds.entry(v.as_str()).or_insert("view"); }
            fg_logic::ir::Name::Rows(r) if !r.starts_with('_') => { code_kinds.entry(r.as_str()).or_insert("derived"); }
            fg_logic::ir::Name::Writer { table, .. } if !table.starts_with('_') => { code_kinds.entry(table.as_str()).or_insert("derived"); }
            _ => {}
        }
    }
    for (name, code_kind) in code_kinds {
        if allowed.contains(name) { continue; }
        let Some(&store_kind) = existing.get(name) else { continue };
        let store_label = match store_kind {
            fg_model::record::TableKind::Editable => "root",
            fg_model::record::TableKind::Op => "derived",
            fg_model::record::TableKind::View => "view",
            fg_model::record::TableKind::System => "system",
        };
        if store_label != code_kind {
            return Err(Error::Invalid(format!(
                "refusing to overwrite '{name}': store has {store_label} table, code defines {code_kind} \
                 (rename, run 'fg table mv', or pass --refresh/--replace)"
            )));
        }
    }
    Ok(())
}
