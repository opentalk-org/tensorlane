//! Store-backed Code <-> Store drift status (`fg status`) and root-cause explanation (`fg explain`).

use crate::Client;
use crate::lane_seed::load_tvar_files;
use arrow_array::{
    Array,
    cast::AsArray,
    types::{Int64Type, UInt64Type},
};
use arrow_schema::DataType;
use fg_lane::{
    ExplainReport, Lowered, PlanReport, Resolved, StatusReport, StoreTableInfo, TableStatusEntry,
    build_explain_report, build_status_report, plan_diff, status::sql_view_key,
};
use fg_model::{Error, Result, ids::Key, record::TableKind};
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
    let mut view_defs: BTreeMap<String, String> = BTreeMap::new();
    if let Ok(batches) = client.sql("SELECT name, kind, rows, options FROM fg.tables").await {
        for b in &batches {
            let (names, kinds, opts) = (
                b.column(0).as_string::<i32>(),
                b.column(1).as_string::<i32>(),
                b.column(3).as_string::<i32>(),
            );
            for i in 0..b.num_rows() {
                if !names.is_null(i) {
                    let name = names.value(i).to_owned();
                    let kind = if kinds.is_null(i) { "table".into() } else { kinds.value(i).to_owned() };
                    if kind == "view" && !opts.is_null(i) {
                        view_defs.insert(name.clone(), opts.value(i).to_owned());
                    }
                    store_tables.push(StoreTableInfo {
                        name,
                        kind,
                        rows: read_opt_i64(b.column(2).as_ref(), i),
                        ..Default::default()
                    });
                }
            }
        }
    }
    let mut versions_by_name: BTreeMap<String, Vec<(u64, i64)>> = BTreeMap::new();
    if let Ok(batches) =
        client.sql("SELECT table_name, version, CAST(committed AS BIGINT) FROM fg.versions").await
    {
        for b in &batches {
            let ts = b.column(0).as_string::<i32>();
            for i in 0..b.num_rows() {
                if !ts.is_null(i)
                    && let Some(ver) = read_opt_i64(b.column(1).as_ref(), i)
                {
                    let comm = read_opt_i64(b.column(2).as_ref(), i).unwrap_or(0);
                    versions_by_name.entry(ts.value(i).to_owned()).or_default().push((ver as u64, comm));
                }
            }
        }
    }
    let mut stored_recipes = Vec::new();
    for st in &mut store_tables {
        let latest = versions_by_name.get(&st.name).and_then(|v| v.last()).copied();
        let mut inp = BTreeMap::new();
        if let Some(def) = view_defs.get(&st.name)
            && let Ok(v) = serde_json::from_str::<serde_json::Value>(def)
        {
            if let Some(sql) = v.get("sql").and_then(|s| s.as_str()) {
                let params = v.get("params").and_then(|s| s.as_str()).unwrap_or("{}");
                stored_recipes.push((st.name.clone(), String::new(), sql_view_key(sql, params)));
            }
            let mut reads: Vec<String> = v
                .get("reads")
                .and_then(|r| r.as_array())
                .map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect())
                .unwrap_or_default();
            if reads.is_empty()
                && let Some(fg_logic::ir::Node::View { sql, .. }) =
                    lowered.graph.nodes.get(&fg_logic::ir::Name::View(st.name.clone()))
            {
                for k in versions_by_name.keys() {
                    if k != &st.name && sql.contains(k.as_str()) {
                        reads.push(k.clone());
                    }
                }
            }
            if let Some((_, lv_comm)) = latest {
                for r in &reads {
                    if let Some(svs) = versions_by_name.get(r.as_str())
                        && let Some(&(sv_ver, _)) = svs.iter().rev().find(|(_, c)| *c <= lv_comm)
                    {
                        inp.insert(r.clone(), sv_ver);
                    }
                }
            }
        }
        st.version = latest.map(|(v, _)| v);
        st.input_versions = inp;
    }
    let _ = store_uri;
    let plan = plan_diff(lowered, None, &[], &stored_recipes);
    Ok((store_tables, plan))
}

pub(crate) async fn load_stored_view_keys(
    store_uri: &str,
    lowered: Option<&Lowered>,
    store_tables: &mut [StoreTableInfo],
) -> Vec<(String, String, Key)> {
    let cat_path = if let Some(p) = store_uri.strip_prefix("file://") {
        Path::new(p).join("_catalog/catalog.sqlite")
    } else if store_uri.starts_with("s3://") {
        let p = crate::config::s3_catalog_dir(store_uri).join("catalog.sqlite");
        if !p.exists() {
            return vec![];
        }
        p
    } else if !store_uri.contains("://") {
        Path::new(store_uri).join("_catalog/catalog.sqlite")
    } else {
        return vec![];
    };
    let Ok(cat) = fg_coordinator::Catalog::open(&cat_path.display().to_string()).await else {
        return vec![];
    };
    let Ok(tables) = cat.tables().await else { return vec![] };
    let mut versions_by_name = BTreeMap::new();
    for t in &tables {
        if t.dropped.is_none()
            && let Ok(vs) = cat.versions(t.id).await
        {
            versions_by_name.insert(t.name.clone(), vs);
        }
    }
    let mut out = Vec::new();
    for t in &tables {
        if t.dropped.is_some() {
            continue;
        }
        let vs = versions_by_name.get(&t.name);
        let latest = vs.and_then(|v| v.last());
        let mut inp = BTreeMap::new();
        if t.kind == TableKind::View
            && let Some(def) = t.definition.as_deref()
            && let Ok(v) = serde_json::from_str::<serde_json::Value>(def)
        {
            if let Some(sql) = v.get("sql").and_then(|s| s.as_str()) {
                let params = v.get("params").and_then(|s| s.as_str()).unwrap_or("{}");
                out.push((t.name.clone(), String::new(), sql_view_key(sql, params)));
            }
            let mut reads: Vec<String> = v
                .get("reads")
                .and_then(|r| r.as_array())
                .map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect())
                .unwrap_or_default();
            if reads.is_empty()
                && let Some(low) = lowered
                && let Some(fg_logic::ir::Node::View { sql, .. }) =
                    low.graph.nodes.get(&fg_logic::ir::Name::View(t.name.clone()))
            {
                for k in versions_by_name.keys() {
                    if k != &t.name && sql.contains(k.as_str()) {
                        reads.push(k.clone());
                    }
                }
            }
            if let Some(lv) = latest {
                for r in &reads {
                    if let Some(svs) = versions_by_name.get(r.as_str())
                        && let Some(sv) = svs.iter().rev().find(|x| x.committed <= lv.committed)
                    {
                        inp.insert(r.clone(), sv.version);
                    }
                }
            }
        }
        if let Some(st) = store_tables.iter_mut().find(|s| s.name == t.name) {
            st.version = latest.map(|v| v.version);
            st.input_versions = inp;
        }
    }
    let mut seen_views: std::collections::BTreeSet<String> = out.iter().map(|(n, _, _)| n.clone()).collect();
    let jobs = cat
        .rows::<fg_model::record::Job>(fg_model::record::Query {
            filter: Some("status IN ('succeeded','partial') AND ir IS NOT NULL".into()),
            order: Some("submitted DESC".into()),
            limit: Some(200),
            ..Default::default()
        })
        .await
        .unwrap_or_default();
    for j in jobs {
        let Some(ir) = j.ir.as_deref() else { continue };
        let Ok(g) = fg_logic::ir::GraphSpec::decode(ir.as_bytes()) else { continue };
        for (name, node) in &g.nodes {
            if let (fg_logic::ir::Name::View(v), fg_logic::ir::Node::View { sql, params }) = (name, node)
                && seen_views.insert(v.clone())
            {
                let vk = fg_lane::sql_view_key_in_graph(sql, params, &g, &g.ve_tables);
                out.push((v.clone(), String::new(), vk));
            }
        }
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
) -> Result<BTreeSet<String>> {
    let Some(cat) = client.catalog() else { return Ok(BTreeSet::new()) };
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
    Ok(existing.into_keys().collect())
}

pub(crate) async fn load_prev_job_recipes(
    c: &Client,
    low: &fg_lane::Lowered,
    base: Option<&Path>,
    branch: Option<&str>,
    out: &mut Vec<(String, String, Key)>,
) {
    let q = "SELECT tlane FROM fg.jobs WHERE status IN ('succeeded', 'partial') AND tlane IS NOT NULL AND tlane != '' ORDER BY started DESC LIMIT 8";
    let bq = branch.map(|b| {
        let eb = b.replace('\'', "''");
        format!("SELECT j.tlane FROM fg.refs r JOIN fg.jobs j ON j.id = r.run_id WHERE r.name IN ('refs/heads/{eb}', 'refs/tags/{eb}', '{eb}') AND j.tlane IS NOT NULL AND j.tlane != '' LIMIT 1")
    });
    let mut jbs = if let Some(s) = bq { c.sql(&s).await.unwrap_or_default() } else { vec![] };
    if !jbs.iter().any(|b| b.num_rows() > 0) {
        let Ok(bs) = c.sql(q).await else { return };
        jbs = bs;
    }
    let mut snaps: Vec<String> = Vec::new();
    for b in &jbs {
        let col = b.column(0).as_string::<i32>();
        for i in 0..b.num_rows() {
            if !col.is_null(i) && !snaps.iter().any(|p| p == col.value(i)) {
                snaps.push(col.value(i).to_owned());
            }
        }
    }
    let proj = low.project.as_deref().or_else(|| {
        low.table_names.values().find_map(|v| {
            let mut ps = v.split('.');
            let (p, _, _) = (ps.next()?, ps.next()?, ps.next()?);
            Some(p)
        })
    });
    for prev_src in snaps.into_iter().rev() {
        let Ok(file) = fg_lane::parse(&prev_src) else { continue };
        let Ok(mut res) = fg_lane::resolve_file(file) else { continue };
        if let Some(b) = base {
            res.entry = b.join("<prev>.lane");
        }
        let Ok(rep) = fg_lane::check(&res, false) else { continue };
        let prev = fg_lane::lower_with_project(&res, &rep, &fg_lane::TvarBindings::default(), proj);
        for (name, node) in &prev.graph.nodes {
            match (name, node) {
                (
                    fg_logic::ir::Name::Column { table, column },
                    fg_logic::ir::Node::Column { op, params, constants, .. },
                ) => {
                    let rk = fg_logic::keys::recipe_key(
                        &op.op_key,
                        &constants.0,
                        &fg_logic::keys::binding(params.values()),
                    );
                    out.push((table.clone(), column.clone(), rk));
                }
                (
                    fg_logic::ir::Name::Rows(t) | fg_logic::ir::Name::Actor(t) | fg_logic::ir::Name::Value(t),
                    fg_logic::ir::Node::Rows { op, params, constants, .. }
                    | fg_logic::ir::Node::Actor { op, params, constants }
                    | fg_logic::ir::Node::Value { op, params, constants },
                ) => {
                    let rk = fg_logic::keys::recipe_key(
                        &op.op_key,
                        &constants.0,
                        &fg_logic::keys::binding(params.values()),
                    );
                    out.push((t.clone(), String::new(), rk));
                }
                (fg_logic::ir::Name::View(t), fg_logic::ir::Node::View { sql, params }) => {
                    let sk = fg_lane::sql_view_key_in_graph(sql, params, &prev.graph, &prev.ve_tables);
                    out.push((t.clone(), String::new(), sk));
                }
                _ => {}
            }
        }
    }
}
