//! Value-Edge Code <-> Store drift status (`StatusReport`) and root-cause explanation (`ExplainReport`).

use crate::lower::{Lowered, PlanEntry, PlanReport, PlanStatus};
pub use crate::plan::sql_view_key;
use crate::resolve::Resolved;
use fg_logic::ir::Name;
use fg_model::ids::{Domain, Key};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriftBucket {
    InSync,
    Stale,
    NotRun,
    Orphan,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreTableInfo {
    pub name: String,
    pub kind: String,
    pub rows: Option<i64>,
    pub bytes: Option<i64>,
    pub job: Option<String>,
    #[serde(default)]
    pub version: Option<u64>,
    #[serde(default)]
    pub input_versions: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableStatusEntry {
    pub name: String,
    pub kind: String,
    pub bucket: DriftBucket,
    pub rows: Option<i64>,
    pub bytes: Option<i64>,
    pub job: Option<String>,
    pub source_file: Option<String>,
    pub line: Option<usize>,
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_key: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusReport {
    pub project: String,
    pub store: String,
    pub store_kind: String,
    pub manifest: String,
    pub in_sync: Vec<TableStatusEntry>,
    pub stale: Vec<TableStatusEntry>,
    pub not_run: Vec<TableStatusEntry>,
    pub orphans: Vec<TableStatusEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainCause {
    pub node: String,
    pub op_name: Option<String>,
    pub status: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainReport {
    pub project: String,
    pub store: String,
    pub target: String,
    pub bucket: DriftBucket,
    pub rows: Option<i64>,
    pub job: Option<String>,
    pub source_file: Option<String>,
    pub line: Option<usize>,
    pub root_causes: Vec<ExplainCause>,
    pub cached_upstream: usize,
    pub total_upstream: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_key: Option<String>,
}

pub fn classify_store_kind(store_uri: &str) -> String {
    let l = store_uri.to_ascii_lowercase();
    if l.starts_with("r2://") || l.contains("r2.cloudflarestorage.com") {
        "R2".into()
    } else if l.starts_with("s3://") {
        "S3".into()
    } else if ["http://", "https://", "gs://", "az://"].iter().any(|p| l.starts_with(p)) {
        "REMOTE".into()
    } else {
        "LOCAL".into()
    }
}

/// Build a concise Value-Edge status report from lowered graph, plan diff, and store info.
pub fn build_status_report(
    _resolved: &Resolved,
    lowered: &Lowered,
    plan: &PlanReport,
    store_tables: &[StoreTableInfo],
    manifest: &str,
    store: &str,
    project: &str,
) -> StatusReport {
    let plan_map: HashMap<&str, &PlanEntry> = plan.entries.iter().map(|e| (e.node.as_str(), e)).collect();
    let store_map: HashMap<&str, &StoreTableInfo> =
        store_tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let mut code_syms: BTreeMap<String, String> = BTreeMap::new();
    for t in &lowered.tables {
        if !t.name.starts_with('_') {
            code_syms.insert(t.name.clone(), "table".into());
        }
    }
    for name in lowered.graph.nodes.keys() {
        let (n, k) = match name {
            Name::View(v) => (v.as_str(), "view"),
            Name::Rows(r) | Name::Column { table: r, .. } | Name::Writer { table: r, .. } => {
                (r.as_str(), "table")
            }
            Name::Value(v) => (v.as_str(), "value"),
            Name::Actor(_) => continue,
        };
        if !n.starts_with('_') {
            code_syms.entry(n.to_owned()).or_insert_with(|| k.to_owned());
        }
    }

    let (mut in_sync, mut stale, mut not_run, mut orphans) = (vec![], vec![], vec![], vec![]);
    let mut seen = BTreeSet::new();
    for (name, kind) in &code_syms {
        seen.insert(name.as_str());
        let st = store_map.get(name.as_str()).copied();
        let entry = plan_map.get(name.as_str()).copied();
        let (bucket, reason) = classify(st, entry, &store_map);
        let key = node_build_key(name, kind, entry, st, &store_map);
        let row = TableStatusEntry {
            name: name.clone(),
            kind: kind.clone(),
            bucket,
            rows: st.and_then(|s| s.rows),
            bytes: st.and_then(|s| s.bytes),
            job: st.and_then(|s| s.job.clone()),
            source_file: None,
            line: None,
            reason,
            build_key: Some(key),
        };
        match bucket {
            DriftBucket::InSync => in_sync.push(row),
            DriftBucket::Stale => stale.push(row),
            DriftBucket::NotRun => not_run.push(row),
            DriftBucket::Orphan => orphans.push(row),
        }
    }
    for st in store_tables {
        if !st.name.starts_with("fg.") && !st.name.starts_with('_') && !seen.contains(st.name.as_str()) {
            orphans.push(TableStatusEntry {
                name: st.name.clone(),
                kind: st.kind.clone(),
                bucket: DriftBucket::Orphan,
                rows: st.rows,
                bytes: st.bytes,
                job: st.job.clone(),
                source_file: None,
                line: None,
                reason: Some("not in current graph".into()),
                build_key: None,
            });
        }
    }
    StatusReport {
        project: project.into(),
        store: store.into(),
        store_kind: classify_store_kind(store),
        manifest: manifest.into(),
        in_sync,
        stale,
        not_run,
        orphans,
    }
}

pub fn build_explain_report(
    _resolved: &Resolved,
    lowered: &Lowered,
    plan: &PlanReport,
    store_tables: &[StoreTableInfo],
    target: &str,
    store: &str,
    project: &str,
) -> ExplainReport {
    let resolved_name = lowered.table_names.get(target).map(String::as_str).unwrap_or(target);
    let store_map: HashMap<&str, &StoreTableInfo> =
        store_tables.iter().map(|t| (t.name.as_str(), t)).collect();
    let st = store_map.get(resolved_name).copied();
    let entry = plan.entries.iter().find(|e| e.node == resolved_name);
    let (bucket, reason) = classify(st, entry, &store_map);
    let mut root_causes = Vec::new();
    let (mut cached, mut total) = (0, 0);
    for e in &plan.entries {
        if e.node.starts_with('_') {
            continue;
        }
        total += 1;
        if e.status == PlanStatus::Cached {
            cached += 1;
        } else {
            root_causes.push(ExplainCause {
                node: e.node.clone(),
                op_name: e.op_name.clone(),
                status: format!("{:?}", e.status).to_lowercase(),
                reason: format!("{:?}", e.status).to_lowercase(),
            });
        }
    }
    if root_causes.is_empty()
        && let Some(r) = reason
    {
        root_causes.push(ExplainCause {
            node: resolved_name.into(),
            op_name: None,
            status: "stale".into(),
            reason: r,
        });
    }
    ExplainReport {
        project: project.into(),
        store: store.into(),
        target: resolved_name.into(),
        bucket,
        rows: st.and_then(|s| s.rows),
        job: st.and_then(|s| s.job.clone()),
        source_file: None,
        line: None,
        root_causes,
        cached_upstream: cached,
        total_upstream: total,
        build_key: Some(node_build_key(
            resolved_name,
            st.map_or("", |s| s.kind.as_str()),
            entry,
            st,
            &store_map,
        )),
    }
}

fn node_build_key(
    name: &str,
    kind: &str,
    entry: Option<&PlanEntry>,
    st: Option<&StoreTableInfo>,
    store_map: &HashMap<&str, &StoreTableInfo>,
) -> String {
    let mut parts: Vec<Vec<u8>> = vec![name.as_bytes().to_vec(), kind.as_bytes().to_vec()];
    if let Some(e) = entry {
        if let Some(k) = e.op_key {
            parts.push(k.0.to_vec());
        }
        if let Some(k) = e.recipe_key {
            parts.push(k.0.to_vec());
        }
    }
    if let Some(s) = st {
        for src in s.input_versions.keys() {
            let v = store_map.get(src.as_str()).and_then(|t| t.version).unwrap_or(0);
            parts.push(format!("{src}:{v}").into_bytes());
        }
    }
    let refs: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
    Key::derive(Domain::Edge, &refs).to_string()
}

fn classify(
    st: Option<&StoreTableInfo>,
    entry: Option<&PlanEntry>,
    store_map: &HashMap<&str, &StoreTableInfo>,
) -> (DriftBucket, Option<String>) {
    match (st, entry) {
        (None, _) => (DriftBucket::NotRun, Some("not materialized yet".into())),
        (Some(_), Some(e)) if e.status != PlanStatus::Cached => {
            (DriftBucket::Stale, Some(format!("{:?}", e.status).to_lowercase()))
        }
        (Some(s), _) => {
            for (src, &v_old) in &s.input_versions {
                if let Some(v_new) = store_map.get(src.as_str()).and_then(|t| t.version)
                    && v_new > v_old
                {
                    return (
                        DriftBucket::Stale,
                        Some(format!("root table '{src}' changed (v{v_old} -> v{v_new})")),
                    );
                }
            }
            (DriftBucket::InSync, None)
        }
    }
}
