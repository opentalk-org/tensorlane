//! Value-Edge run metadata & live snapshot helpers for `.lane` execution.

use crate::Client;
use crate::lane::{extract_name_keys, quote_ident};
use arrow_array::Array;
use fg_lane::{CheckReport, Lowered, TableSeed};
use fg_model::ids::{Domain, JobId, Key};
use std::collections::BTreeMap;
use std::path::Path;

pub(crate) fn supergroup_key(_src: &str, _slot: usize, ch: &[Key]) -> Key {
    match ch.first() {
        Some(g0) if ch.len() < fg_model::edge::SUPERGROUP_SIZE => {
            Key::derive(Domain::Supergroup, &[b"tail", &g0.0])
        }
        _ => fg_logic::value_edge::supergroup_hash(ch),
    }
}

pub(crate) fn base_col_stats_edge(_src: &str, col: &str) -> Key {
    Key::derive(Domain::Edge, &[b"__base_stats__", col.as_bytes()])
}

pub(crate) fn extract_id_col(b: &arrow_array::RecordBatch) -> Option<Vec<String>> {
    let idx = b.schema().index_of("_id").or_else(|_| b.schema().index_of("id")).ok()?;
    let arr = b.column(idx).as_any().downcast_ref::<arrow_array::StringArray>()?;
    Some((0..arr.len()).map(|i| arr.value(i).to_owned()).collect())
}

pub(crate) fn row_input_key(b: &arrow_array::RecordBatch, row: usize) -> fg_model::Result<Key> {
    if let Some(a) = b.column(0).as_any().downcast_ref::<arrow_array::StringArray>() {
        return Ok(Key::derive(Domain::Cell, &[a.value(row).as_bytes()]));
    }
    Ok(Key::derive(Domain::Cell, &[&fg_store::store::encode_batch(&b.slice(row, 1))?]))
}

pub(crate) fn lsm_tail(e: Vec<(Key, fg_model::edge::IndexValue)>) -> fg_model::Result<Vec<u8>> {
    if e.is_empty() {
        Ok(vec![])
    } else {
        fg_store::index::encode_lsm_run(&fg_store::index::LsmRun::build(0, e))
    }
}

fn resolve_ve_store(base: &Path, low: &Lowered) -> Option<String> {
    let home = || {
        let p = low.project.as_deref()?;
        std::env::var("HOME").ok().map(|h| Path::new(&h).join(".fieldgraph").join(p).display().to_string())
    };
    let raw = low
        .default_store
        .clone()
        .or_else(|| std::env::var("FG_STORE").ok().filter(|s| !s.trim().is_empty()))
        .or_else(home)?;
    if ["http://", "https://"].iter().any(|p| raw.starts_with(p)) {
        return None;
    }
    let rel = !raw.contains("://") && Path::new(&raw).is_relative();
    Some(if rel { base.join(&raw).display().to_string() } else { raw })
}

fn now_ms() -> i64 {
    std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64
}

async fn open_engine(client: &Client, base: &Path, lowered: &Lowered) -> Option<crate::engine::Engine> {
    if let (Some(cat), Some(st)) = (client.catalog(), client.store()) {
        return Some(crate::engine::Engine::new(st.clone(), cat.ve().clone()));
    }
    let res = resolve_ve_store(base, lowered)?;
    crate::engine::Engine::open(&res).await.ok()
}

pub async fn snapshot_live_run(client: &Client, base: &Path, lowered: &Lowered, job: JobId) {
    if let Some(ve) = open_engine(client, base, lowered).await {
        snapshot_ve_tables(&ve, client, lowered, job, now_ms(), true).await;
    }
}

async fn snapshot_ve_tables(
    ve: &crate::engine::Engine,
    client: &Client,
    low: &Lowered,
    job: JobId,
    now: i64,
    prefer_live: bool,
) {
    let ok = |t: &str| !t.starts_with("fg.") && !t.starts_with('_');
    let mut tbls: BTreeMap<String, String> = low
        .seeds
        .iter()
        .filter(|(t, _)| ok(t))
        .map(|(t, s)| (t.clone(), if let TableSeed::Store(u) = s { u.clone() } else { t.clone() }))
        .collect();
    for t in low.tables.iter().filter(|t| ok(&t.name)) {
        tbls.entry(t.name.clone()).or_insert_with(|| t.name.clone());
    }
    for n in low.graph.nodes.keys() {
        if let fg_logic::ir::Name::View(v) = n
            && ok(v)
        {
            tbls.entry(v.clone()).or_insert_with(|| v.clone());
        }
    }
    let mut snap: fg_store::sql::RunSnapshot = BTreeMap::new();
    for (tbl, src) in tbls {
        let empty = BTreeMap::new();
        let mut b = if prefer_live {
            vec![]
        } else {
            ve.build_group_bindings(&src, &[], &empty).await.unwrap_or_default()
        };
        if b.is_empty()
            && let Ok(bs) = client.sql(&format!("SELECT * FROM {}", quote_ident(&tbl))).await
        {
            let tgt = if prefer_live { format!("{src}@{job}") } else { src.clone() };
            let mut cols = vec![];
            for batch in bs.iter().filter(|b| b.num_rows() > 0) {
                if cols.is_empty() {
                    cols = batch.schema().fields().iter().map(|f| f.name().clone()).collect();
                }
                let _ = ve.upsert_source(&tgt, vec![], Some(batch), now).await;
            }
            if !cols.is_empty() {
                b = ve.build_group_bindings(&tgt, &cols, &empty).await.unwrap_or_default();
            }
        }
        if b.is_empty() && prefer_live {
            b = ve.build_group_bindings(&src, &[], &empty).await.unwrap_or_default();
        }
        if !b.is_empty() {
            snap.insert(tbl.clone(), b.clone());
            for (loc, _) in low.table_names.iter().filter(|(l, s)| *s == &tbl && *l != &tbl) {
                snap.entry(loc.clone()).or_insert_with(|| b.clone());
            }
        }
    }
    if let Ok(p) = serde_json::to_vec(&snap) {
        let (jid, proj) = (job.to_string(), low.project.as_deref().unwrap_or("default"));
        let pinned = ve.catalog.run_snapshot(&jid).await.ok().flatten().is_some_and(|x| x.2);
        let _ =
            fg_store::store::record_run_snapshot(&ve.store, &ve.catalog, &jid, proj, p, pinned, now).await;
    }
}

pub(crate) async fn record_ve_run_metadata(
    client: &Client,
    base: &Path,
    lowered: &Lowered,
    rep: Option<&CheckReport>,
    keep: &[String],
    job: JobId,
) {
    if keep.is_empty() && lowered.op_cache_modes.is_empty() && lowered.default_store.is_none() {
        return;
    }
    let Some(ve) = open_engine(client, base, lowered).await else { return };
    let now = now_ms();
    if !keep.is_empty()
        && let Some(rep) = rep
        && let Ok(bs) = client.sql("SELECT name, op_key FROM fg.ops WHERE current = true").await
    {
        let mut pairs = Vec::new();
        extract_name_keys(&bs, &mut pairs);
        let prev: BTreeMap<String, Key> = pairs.into_iter().collect();
        let ops: Vec<_> = rep
            .ops
            .iter()
            .filter_map(|(full, info)| {
                let m = keep.iter().any(|k| k == full || k == &info.local_name || k == "*");
                let old_fn = *prev.get(&info.local_name).or_else(|| prev.get(full))?;
                (m && old_fn != info.op_key)
                    .then_some(fg_model::edge::CommitOp::SetFnKeep { new_fn: info.op_key, old_fn })
            })
            .collect();
        let _ = ve.commit_ops(ops, now).await;
    }
    if !lowered.op_cache_modes.is_empty()
        && let Some(rep) = rep
    {
        let km = ve.catalog.keep_map().await.unwrap_or_default();
        let ops: Vec<_> = rep
            .ops
            .iter()
            .filter_map(|(full, info)| {
                let cm =
                    lowered.op_cache_modes.get(full).or_else(|| lowered.op_cache_modes.get(&info.local_name));
                let mode = match cm {
                    Some(fg_model::edge::CacheMode::Value) => fg_model::edge::FnIndexMode::ValueIndexed,
                    Some(fg_model::edge::CacheMode::Group) => fg_model::edge::FnIndexMode::GroupOnly,
                    _ => return None,
                };
                Some(fg_model::edge::CommitOp::SetFnIndexMode { canon_fn: km.canon_fn(info.op_key), mode })
            })
            .collect();
        let _ = ve.commit_ops(ops, now).await;
    }
    snapshot_ve_tables(&ve, client, lowered, job, now, false).await;
}
