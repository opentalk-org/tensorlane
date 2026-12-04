//! Zero-copy `derivation_key` catalog aliasing and `fg status` derivation matching.

use crate::Client;
use fg_lane::{DriftBucket, Lowered, StatusReport, StoreTableInfo, derivation_keys, is_derived_table};
use fg_logic::ir::{GraphSpec, Name, Node, Param, Target};
use fg_model::Result;
use fg_model::record::TableKind;
use fg_model::rpc::Rpc;
use fg_store::catalog::Catalog;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

/// Check each derived table in `lowered` against the catalog's `derivations` table.
///
/// When `new_name` does not yet have materialized rows in the store, and another live materialized
/// table `existing_name` already recorded the exact same `derivation_key`, register `new_name` as a
/// zero-copy SQL view over `existing_name` (0 storage bytes copied, 0 Python calls) and return the
/// `new_name -> existing_name` alias map.
pub(crate) async fn alias_derived_tables(
    client: &Client,
    lowered: &Lowered,
    refresh: &[String],
) -> Result<BTreeMap<String, String>> {
    let Some(cat) = client.catalog() else { return Ok(BTreeMap::new()) };
    let dks = derivation_keys(lowered);
    let tables = cat.tables().await?;
    let by_name: HashMap<&str, &fg_model::record::Table> =
        tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let mut aliases = BTreeMap::new();

    for (new_name, dk) in &dks {
        if !is_derived_table(lowered, new_name) || refresh.iter().any(|r| r == new_name) {
            continue;
        }
        let Some(existing_name) = cat.lookup_derivation(&dk.to_string()).await? else { continue };
        if existing_name == *new_name {
            continue;
        }
        let Some(existing) = by_name.get(existing_name.as_str()) else { continue };
        let existing_ready = existing.kind == TableKind::View || cat.head(existing.id).await?.is_some();
        if !existing_ready {
            continue;
        }

        let alias_sql = format!("SELECT * FROM \"{}\"", existing_name.replace('"', "\"\""));
        match by_name.get(new_name.as_str()) {
            None => {
                let rpc = Rpc::DefineView {
                    name: new_name.clone(),
                    sql: alias_sql,
                    params: "{}".into(),
                    ir: None,
                };
                client.rpc(rpc, vec![]).await?;
                aliases.insert(new_name.clone(), existing_name);
            }
            Some(cur) if cur.kind == TableKind::View && cat.head(cur.id).await?.is_none() => {
                if cur.definition.as_deref().is_some_and(|d| d.contains(&existing_name)) {
                    aliases.insert(new_name.clone(), existing_name);
                }
            }
            Some(cur) if cat.head(cur.id).await?.is_none() => {
                let rpc = Rpc::DefineView {
                    name: new_name.clone(),
                    sql: alias_sql,
                    params: "{}".into(),
                    ir: None,
                };
                if client.rpc(rpc, vec![]).await.is_ok() {
                    aliases.insert(new_name.clone(), existing_name);
                }
            }
            _ => {}
        }
    }
    Ok(aliases)
}

/// Remove aliased tables' producer nodes and targets from `graph`, rewriting downstream reads to
/// point at the canonical materialized table.
pub(crate) fn prune_aliased_graph(graph: &mut GraphSpec, aliases: &BTreeMap<String, String>) {
    if aliases.is_empty() {
        return;
    }
    graph.targets.retain(|t| match t {
        Target::Table(n) | Target::Column { table: n, .. } | Target::Writer { table: n, .. } => {
            !aliases.contains_key(n)
        }
        Target::Value(_) => true,
    });
    let old_nodes = std::mem::take(&mut graph.nodes);
    for (name, mut node) in old_nodes {
        let belongs_to_alias = match &name {
            Name::Rows(t) | Name::View(t) | Name::Column { table: t, .. } | Name::Writer { table: t, .. } => {
                aliases.contains_key(t)
            }
            Name::Value(_) | Name::Actor(_) => false,
        };
        if belongs_to_alias {
            continue;
        }
        let new_name = match name {
            Name::Writer { table, source } => {
                let src = aliases.get(&source).cloned().unwrap_or(source);
                Name::Writer { table, source: src }
            }
            other => other,
        };
        rewrite_node_refs(&mut node, aliases);
        graph.nodes.insert(new_name, node);
    }
}

fn rewrite_node_refs(node: &mut Node, aliases: &BTreeMap<String, String>) {
    match node {
        Node::Rows { over, params, .. } => {
            if let Some(o) = over.as_mut()
                && let Some(canon) = aliases.get(o.as_str())
            {
                *o = canon.clone();
            }
            params.values_mut().for_each(|p| rewrite_param_refs(p, aliases));
        }
        Node::Column { params, .. } | Node::Value { params, .. } | Node::Actor { params, .. } => {
            params.values_mut().for_each(|p| rewrite_param_refs(p, aliases));
        }
        Node::View { .. } | Node::Writer { .. } => {}
    }
}

fn rewrite_param_refs(p: &mut Param, aliases: &BTreeMap<String, String>) {
    match p {
        Param::Stream { table, .. } | Param::Result { table, .. } => {
            if let Some(canon) = aliases.get(table.as_str()) {
                *table = canon.clone();
            }
        }
        Param::List(xs) => xs.iter_mut().for_each(|x| rewrite_param_refs(x, aliases)),
        Param::Map(m) => m.values_mut().for_each(|x| rewrite_param_refs(x, aliases)),
        _ => {}
    }
}

/// Record `(derivation_key, table_name, project)` in `derivations` for all non-aliased derived tables.
pub(crate) async fn record_derivations(
    client: &Client,
    lowered: &Lowered,
    aliases: &BTreeMap<String, String>,
) {
    let Some(cat) = client.catalog() else { return };
    let project = lowered.project.as_deref().unwrap_or("default");
    for (name, dk) in derivation_keys(lowered) {
        if is_derived_table(lowered, &name) && !aliases.contains_key(&name) {
            let _ = cat.record_derivation(&dk.to_string(), &name, project).await;
        }
    }
}

/// In `fg status`, promote code tables whose `derivation_key` already exists in `derivations` under
/// another materialized table to `InSync` with a zero-copy rename/share reason.
pub(crate) async fn apply_derivation_status(
    client: &Client,
    lowered: &Lowered,
    store_uri: &str,
    store_tables: &[StoreTableInfo],
    report: &mut StatusReport,
) {
    let owned_cat = match client.catalog() {
        Some(_) => None,
        None => open_local_catalog(store_uri).await,
    };
    let Some(cat) = client.catalog().or(owned_cat.as_ref()) else { return };
    let Ok(rows) = cat.all_derivations().await else { return };
    if rows.is_empty() {
        return;
    }
    let deriv_map: HashMap<String, String> = rows.into_iter().collect();
    let store_map: HashMap<&str, &StoreTableInfo> =
        store_tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let dks = derivation_keys(lowered);

    let promote = |entries: &mut Vec<fg_lane::TableStatusEntry>, in_sync: &mut Vec<fg_lane::TableStatusEntry>| {
        let mut keep = Vec::with_capacity(entries.len());
        for mut e in entries.drain(..) {
            let matched = dks.get(&e.name).and_then(|dk| deriv_map.get(&dk.to_string())).filter(|ex| {
                ex.as_str() != e.name.as_str() && store_map.contains_key(ex.as_str())
            });
            if let Some(existing) = matched {
                if let Some(st) = store_map.get(existing.as_str()) {
                    e.rows = e.rows.or(st.rows);
                    e.bytes = e.bytes.or(st.bytes);
                    e.job = e.job.or_else(|| st.job.clone());
                }
                e.bucket = DriftBucket::InSync;
                e.reason = Some(format!("matches derivation_key of '{existing}' (zero-copy rename/share)"));
                in_sync.push(e);
            } else {
                keep.push(e);
            }
        }
        *entries = keep;
    };

    promote(&mut report.not_run, &mut report.in_sync);
    promote(&mut report.stale, &mut report.in_sync);
}

async fn open_local_catalog(store_uri: &str) -> Option<Catalog> {
    let cat_path = if let Some(p) = store_uri.strip_prefix("file://") {
        Path::new(p).join("_catalog/catalog.sqlite")
    } else if !store_uri.contains("://") {
        Path::new(store_uri).join("_catalog/catalog.sqlite")
    } else {
        return None;
    };
    if !cat_path.is_file() {
        return None;
    }
    Catalog::open(&cat_path.display().to_string()).await.ok()
}
