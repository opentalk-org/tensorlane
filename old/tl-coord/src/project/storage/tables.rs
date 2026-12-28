//! The tables of one storage answer. A table is a name in the code of the
//! runs that produced it, so its versions stay together across code edits
//! that give it another lineage. Sizes add up: an object counts once, for
//! the version that alone uses it or for the table that stored it first.
use crate::project::{
    branches::superseded::{Code, Codes, Output, superseded},
    inputs::Archives,
};
use serde_json::{Value, json};
use tl_core::{Error, Map, Result, Set};
use tl_pack::ArtifactReader;
use tl_store::{Retirement, Store, Usage, Version};

/// Distinct outputs and payload objects of one answer, and the objects of one
/// table root. A larger store answers with `truncated`.
const VERSIONS: usize = 8192;
const OBJECTS: usize = 1 << 19;
const OBJECTS_PER_ROOT: usize = 1 << 16;
/// Old versions of the code that one answer compiles to name their tables.
const COMPILES: usize = 64;

/// What the stored rule decides about one output now.
struct Verdict {
    bytes: u64,
    selected: bool,
    reason: &'static str,
    eligible_at: u64,
}

struct Row {
    version: Version,
    table: usize,
    current: bool,
    evicted: bool,
    keep: Vec<Value>,
    own_bytes: u64,
}

#[derive(Default)]
struct Table {
    name: Option<String>,
    columns: Vec<String>,
    bytes: u64,
}

pub(super) fn account<S>(
    store: &Store<S>,
    repository: &Archives,
    codes: &Codes,
    branch: &str,
    now: u64,
) -> Result<Value>
where
    Store<S>: ArtifactReader + Usage + Retirement,
{
    let footprint = store.footprint()?;
    let policy = store.collector().gc_policy(None)?;
    let (mut versions, mut truncated) = store.collector().versions(policy.gc_pricing.as_ref(), VERSIONS)?;
    let old = superseded(store, repository, codes, &policy, now)?;
    let mut budget = COMPILES;
    let mut head_code = std::sync::Arc::new(Code::default());
    let mut in_head = Set::<Output>::new();
    let mut lineage = Map::<String, usize>::new();
    if let Some(head) = store.head(branch)?.expected {
        head_code = codes.of(store, repository, &head, &mut budget)?.unwrap_or_default();
        let (outputs, _) = store.history().commit_outputs(&head, VERSIONS)?;
        // The head also holds results its code no longer has.
        let named = outputs.into_iter().filter(|o| head_code.nodes.contains(&o.node));
        in_head.extend(named.map(|o| (o.execution.unwrap_or(o.root), o.port)));
        let mut next = Some(head);
        while let Some(commit) = next.filter(|_| lineage.len() < VERSIONS) {
            next = store.history().header(&commit)?.parent;
            lineage.insert(commit, lineage.len());
        }
    }
    // Newest first. Runs within one second follow the branch's own order.
    let place = |v: &Version| (std::cmp::Reverse(v.made_at), lineage.get(&v.commit).copied());
    versions.sort_by_key(place);

    // The head's code names its outputs; older code names what it no longer has.
    let mut named = head_code.names.clone();
    let mut tried = Set::<String>::new();
    for version in &versions {
        if !named.contains_key(&(version.node.clone(), version.port.clone()))
            && tried.insert(version.commit.clone())
            && let Some(code) = codes.of(store, repository, &version.commit, &mut budget)?
        {
            for (output, name) in &code.names {
                named.entry(output.clone()).or_insert_with(|| name.clone());
            }
        }
    }
    let head_names: Set<&String> = head_code.names.values().collect();

    let mut tables = Vec::<Table>::new();
    let mut index = Map::<String, usize>::new();
    let mut rows = Vec::<Row>::new();
    for mut version in versions {
        version.seen_at = old.seen.get(&version.node).copied().unwrap_or(version.seen_at);
        let execution = version.execution.clone().unwrap_or_else(|| version.root.clone());
        let current = in_head.contains(&(execution, version.port.clone()));
        let holding = match &version.execution {
            Some(execution) => store.collector().holding(execution, &version.port, &policy)?,
            None => None,
        };
        // Data written in the code or edited in place has no computed result
        // to withdraw.
        version.source |= holding.is_none();
        let holding = holding.unwrap_or_default();
        // A deleted version is worth a row only where it can be rebuilt.
        if holding.evicted && !current {
            continue;
        }
        let name = named.get(&(version.node.clone(), version.port.clone())).cloned();
        let key = name.clone().unwrap_or_else(|| format!("{}|{}", version.node, version.port));
        let table = *index.entry(key).or_insert_with(|| {
            tables.push(Table { name, ..Default::default() });
            tables.len() - 1
        });
        // `main` does not protect what its code no longer has.
        let left = old.seen.contains_key(&version.node);
        let holders = holding
            .holders
            .iter()
            .filter(|h| !left || (h.kind.as_str(), h.name.as_str()) != ("branch", "main"));
        let mut keep: Vec<Value> = holders.map(|holder| json!(holder)).collect();
        for (held, kind) in [(holding.recovery, "retry"), (holding.offline, "active")] {
            if held {
                keep.push(json!({"kind": kind, "name": ""}));
            }
        }
        rows.push(Row { version, table, current, evicted: holding.evicted, keep, own_bytes: 0 });
    }
    truncated |= measure(store, &mut tables, &mut rows)?;

    let mut verdicts = Map::<Output, Verdict>::new();
    let free = free(store, &policy, &old, now, &mut verdicts)?;
    let mut answers: Vec<Vec<Value>> = tables.iter().map(|_| Vec::new()).collect();
    for row in &rows {
        let output = (row.version.execution.clone().unwrap_or_default(), row.version.port.clone());
        merge(&mut answers[row.table], row, verdicts.get(&output));
    }
    let mut listed = Vec::new();
    for (i, (table, versions)) in tables.iter().zip(answers).enumerate() {
        let of = || rows.iter().filter(move |row| row.table == i);
        let sum = |field: &str| versions.iter().filter_map(|v| v[field].as_u64()).sum::<u64>();
        let source = of().all(|row| row.version.source);
        let here = table.name.as_ref().is_some_and(|name| head_names.contains(name));
        let evicted = of().filter(|row| row.current).any(|row| row.evicted);
        listed.push(json!({
            "key": table.name.clone().unwrap_or_else(|| format!("output {i}")),
            "name": table.name,
            "columns": table.columns,
            "in_code": here || of().any(|row| row.current),
            "source": source,
            "imported": of().all(|row| row.version.imported),
            "evicted": evicted,
            "droppable": here && !source && !evicted && of().any(|row| row.current && !row.version.imported),
            "bytes": table.bytes,
            "shared_bytes": table.bytes.saturating_sub(sum("own_bytes")),
            "free_bytes": sum("free_bytes"),
            "versions": versions,
        }));
    }
    listed.sort_by_key(|table| std::cmp::Reverse(table["bytes"].as_u64()));
    // Objects waiting for deletion are still on disk until a cleanup ends.
    let live: u64 = footprint.kinds.values().map(|kind| kind.bytes).sum();
    let stored = live.saturating_add(footprint.retired.bytes);
    let collections = store.collector().collections()?.into_iter().map(|(id, record)| {
        let mut entry = json!(record);
        entry["id"] = json!(id);
        entry
    });
    Ok(json!({
        "remote": footprint.remote,
        "stored": stored,
        // Actor state, value indexes and space inside partly used files.
        "other_bytes": stored.saturating_sub(tables.iter().map(|table| table.bytes).sum()),
        "policy": policy,
        "auto": store.collector().schedule()?,
        "free": free,
        "tables": listed,
        "collections": collections.collect::<Vec<_>>(),
        "truncated": truncated,
    }))
}

/// Count every object once: oldest version first, so that a table owns what
/// it stored and a later table that reuses it does not count it again.
fn measure<S>(store: &Store<S>, tables: &mut [Table], rows: &mut [Row]) -> Result<bool> {
    // An object's key, the row that alone uses it (or none), and its size.
    let mut owners = Map::<u128, (Option<u32>, u64)>::new();
    let mut truncated = false;
    for i in (0..rows.len()).rev() {
        if rows[i].evicted {
            continue;
        }
        if owners.len() >= OBJECTS {
            return Ok(true);
        }
        let table = rows[i].table;
        let root = rows[i].version.root.clone();
        let visited = store.collector().objects(&root, OBJECTS_PER_ROOT, |id, bytes| {
            // Half of a content hash still tells objects apart.
            let key = id.0.get(..32).and_then(|half| u128::from_str_radix(half, 16).ok()).unwrap_or_default();
            match owners.get_mut(&key) {
                None => {
                    owners.insert(key, (Some(i as u32), bytes));
                    rows[i].own_bytes += bytes;
                    tables[table].bytes += bytes;
                }
                Some((owner, size)) => {
                    if let Some(only) = owner.take() {
                        rows[only as usize].own_bytes -= *size;
                    }
                }
            }
        });
        match visited {
            Ok((columns, cut)) => {
                truncated |= cut;
                tables[table].columns = columns;
            }
            // Withdrawn or replaced since the walk began.
            Err(Error::VersionGone(_)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(truncated)
}

/// The dry run of `tl gc` under the stored policy. `None` while a run is
/// active: collection needs the store to itself.
fn free<S>(
    store: &Store<S>,
    policy: &tl_run::GcPolicy,
    old: &tl_store::Superseded,
    now: u64,
    verdicts: &mut Map<Output, Verdict>,
) -> Result<Option<Value>>
where
    Store<S>: Retirement,
{
    let mut bytes = store.retired_bytes()?;
    if !matches!(policy.eviction, tl_run::Eviction::Manual) {
        let planned = store.collector().collect(policy, old, true, |page, remaining| {
            let decisions = tl_gc::plan_automatic_page(policy, now, remaining, page)?;
            for (item, (selected, reason)) in page.iter().zip(&decisions) {
                let eligible_at = tl_gc::eligible_at(policy, item);
                let verdict = Verdict { bytes: item.bytes, selected: *selected, reason, eligible_at };
                verdicts.insert((item.execution.clone(), item.port.clone()), verdict);
            }
            Ok(decisions.into_iter().map(|(selected, _)| selected).collect())
        });
        match planned {
            Err(Error::PlanStale) => return Ok(None),
            planned => bytes = bytes.saturating_add(planned?),
        }
    }
    match store.collector().expire_failures(policy, true, |_, _| Ok(())) {
        Err(Error::PlanStale) => Ok(None),
        expired => Ok(Some(json!({"bytes": bytes, "failed_runs": expired?}))),
    }
}

/// Add one output to its table's versions. Outputs one run produced for one
/// table are one version of it. Rows arrive newest first.
fn merge(versions: &mut Vec<Value>, row: &Row, verdict: Option<&Verdict>) {
    let version = &row.version;
    let free_bytes = verdict.filter(|v| v.selected).map_or(0, |v| v.bytes);
    if let Some(same) = versions.iter_mut().find(|v| v["commit"] == version.commit.as_str()) {
        for (field, more) in [("own_bytes", row.own_bytes), ("free_bytes", free_bytes)] {
            same[field] = json!(same[field].as_u64().unwrap_or_default() + more);
        }
        same["rows"] = json!(same["rows"].as_u64().unwrap_or_default().max(version.rows));
        same["seen_at"] = json!(same["seen_at"].as_u64().unwrap_or_default().max(version.seen_at));
        same["current"] = json!(same["current"] == true || row.current);
        same["evicted"] = json!(same["evicted"] == true && row.evicted);
        // One unknown cost makes the sum unknown.
        same["rebuild_usd"] =
            json!(same["rebuild_usd"].as_f64().zip(version.rebuild_usd).map(|(a, b)| a + b));
        if let Some(keep) = same["keep"].as_array_mut() {
            let fresh: Vec<Value> = row.keep.iter().filter(|k| !keep.contains(k)).cloned().collect();
            keep.extend(fresh);
        }
        return;
    }
    versions.push(json!({
        "commit": version.commit,
        "run_id": version.run_id,
        "title": version.message.lines().next().unwrap_or_default().chars().take(160).collect::<String>(),
        "seen_at": version.seen_at,
        "rows": version.rows,
        "own_bytes": row.own_bytes,
        "free_bytes": free_bytes,
        "rebuild_usd": version.rebuild_usd,
        "keep": row.keep,
        "current": row.current,
        "evicted": row.evicted,
        // Why the rule leaves it, and until when if that is only its age.
        "reason": verdict.filter(|v| !v.selected).map(|v| v.reason),
        "eligible_at": verdict.map(|v| v.eligible_at),
    }));
}
