//! Where a lease's stored chains resume (core-model §5, F3/F4) and which its new code replaces. F4
//! is per position for a chain's first input: it resumes before the first link that read its earliest
//! change; another input's change restarts it at link 0. Under `keep=` a kept key's chain continues
//! under the keeper, and a stream's output names its writer key (`streamed_by`).

use crate::Shared;
use arrow_array::cast::AsArray;
use fg_logic::chain::Change;
use fg_logic::decide::{self, Decision};
use fg_logic::ir::{GraphSpec, LeaseIr, Name, Node};
use fg_model::fleet::Op;
use fg_model::fleet::{Chain, LinkRow};
use fg_model::formats::Loc;
use fg_model::ids::{Key, Pos, RowAddr, TableId};
use fg_model::lease::{ChainStart, Lease};
use fg_model::part::ChainRecord;
use fg_model::part::LinkRecord;
use fg_model::record::{ChainKind, Query};
use fg_model::wire::Work;
use fg_model::{Error, Result};
use fg_store::catalog::Catalog;

/// The stored chains `lease`'s tables hold for its ops' names under other, unkept keys, with their links'
/// rows (`LeaseState::stale`): new code replaces their output (in rank 0). In a loop's lease one
/// member's change stales every member's chain.
pub(crate) async fn stale(
    s: &Shared,
    lease: &Lease,
    op_keys: &[Key],
) -> Result<Vec<(TableId, ChainRecord, Vec<Loc>)>> {
    let ids = crate::facts::writes(lease).iter().map(|t| t.0.to_string()).collect::<Vec<_>>().join(", ");
    if op_keys.is_empty() || lease.region.rank.is_some_and(|r| r.0 > 0) {
        return Ok(vec![]);
    }
    let q = |filter: String, binds| Query { filter: Some(filter), binds, ..Query::default() };
    let chains = format!("SELECT op_key FROM chains WHERE table_id IN ({ids}) AND links > 0");
    let ops = s.catalog.rows::<Op>(q(format!("op_key IN ({chains})"), vec![])).await?;
    let kept = lease.state.keeps.iter().flat_map(|k| &k.1);
    let current: Vec<Key> = op_keys.iter().chain(kept).copied().collect();
    // The names of the ops it runs, from its graph: a new op's row is recorded after its leases.
    let Work::Graph(ir) = &lease.work else { return Ok(vec![]) };
    let ir = LeaseIr::decode(ir)?;
    let named = ir.run.iter().filter_map(|n| crate::options::op_of(&ir.graph, n));
    let names: std::collections::BTreeSet<&str> =
        named.filter(|o| op_keys.contains(&o.op_key)).map(|o| o.name.as_str()).collect();
    let old =
        |k: &Key| !current.contains(k) && ops.iter().any(|o| o.op_key == *k && names.contains(&*o.name));
    let mut out = vec![];
    let all = s.catalog.rows::<Chain>(q(format!("table_id IN ({ids}) AND links > 0"), vec![])).await?;
    let reset = crate::facts::writes(lease).len() > 1 && all.iter().any(|c| old(&c.op_key));
    // A chain run under another `limit=` read another input: no link of it holds, not even by cutoff.
    let mut limits = std::collections::BTreeMap::new();
    for c in all.iter().filter(|c| current.contains(&c.op_key)) {
        limits.insert(c.job, limit(&s.catalog, c.job).await?);
    }
    let resets = |c: &Chain| current.contains(&c.op_key) && (reset || limits[&c.job] != lease.options.limit);
    for c in all.into_iter().filter(|c| old(&c.op_key) || resets(c)) {
        let links =
            s.catalog.rows::<LinkRow>(q("call_key = ?".into(), vec![c.call_key.to_string().into()])).await?;
        let mut rows = vec![];
        for l in links {
            let loc: Vec<Loc> =
                serde_json::from_str(&l.rows).map_err(|e| Error::Corrupt(format!("links row: {e}")))?;
            rows.extend(loc);
        }
        let (call_key, op_key, block, kind, status) = (c.call_key, c.op_key, c.block, c.kind, c.status);
        let seed = c.seed as u64;
        out.push((c.table_id, ChainRecord { call_key, op_key, block, kind, status, links: 0, seed }, rows));
    }
    Ok(out)
}

/// Where `lease` starts the non-stale stored chains of `op_keys` it writes: the first link to compute,
/// the stored links `k >= from - 1` and their states' locations (one pack lookup per table).
pub(crate) async fn starts(s: &Shared, lease: &Lease, op_keys: &[Key]) -> Result<Vec<ChainStart>> {
    let tables = crate::facts::writes(lease);
    let ids = tables.iter().map(|t| t.0.to_string()).collect::<Vec<_>>().join(", ");
    let by_table = |filter: String, order: &str| Query {
        filter: Some(filter),
        order: Some(order.into()),
        ..Query::default()
    };
    let chains = s.catalog.rows::<Chain>(by_table(format!("table_id IN ({ids})"), "call_key")).await?;
    // A kept key's chain continues under the key that keeps it (`keep=`).
    let kept: Vec<Key> = lease.state.keeps.iter().flat_map(|k| k.1.iter().copied()).collect();
    let stale = |c: &Chain| lease.state.stale.iter().any(|s| s.1.call_key == c.call_key);
    let ours = |c: &Chain| (op_keys.contains(&c.op_key) || kept.contains(&c.op_key)) && !stale(c);
    let chains: Vec<Chain> = chains.into_iter().filter(ours).collect();
    if chains.is_empty() {
        return Ok(vec![]);
    }
    let of_table = format!("call_key IN (SELECT call_key FROM chains WHERE table_id IN ({ids}))");
    let mut links = s.catalog.rows::<LinkRow>(by_table(of_table, "call_key, k")).await?;
    let ir = match &lease.work {
        Work::Graph(ir) => LeaseIr::decode(ir)?,
        Work::System(_) => return Ok(vec![]),
    };
    let mut out = vec![];
    for c in chains {
        let split = links.partition_point(|l| l.call_key <= c.call_key);
        let mine = links.drain(..split).filter(|l| l.call_key == c.call_key).map(crate::chains::record);
        let mine: Vec<LinkRecord> = mine.collect::<Result<_>>()?;
        let read = mine.last().map_or(0, |l| l.read_version);
        let changes = match c.kind {
            ChainKind::Source => Some(vec![]),
            _ => changes(s, (lease, &ir), &streams(&ir, lease, c.op_key), read).await?,
        };
        let refresh = lease.options.refresh.contains(&c.op_key);
        let stored = decide::Stored { status: c.status, links: &mine };
        let from = match changes {
            None => 0,
            Some(changes) => match decide::chain(Some(stored), &changes, false, refresh) {
                Decision::From(j) => j,
                Decision::Hit | Decision::Covered => mine.len() as u64,
            },
        };
        // Every link: an edit in the lease may reopen one before `from`.
        out.push(ChainStart { call_key: c.call_key, block: c.block, from, links: mine });
    }
    Ok(out)
}

/// The tables the chain of `op_key` (or of the key keeping it) streams over, in parameter order.
fn streams(ir: &LeaseIr, lease: &Lease, op_key: Key) -> Vec<String> {
    let keeps = |k: &Key| lease.state.keeps.iter().any(|(new, old)| *new == *k && old.contains(&op_key));
    let ours = |n: &&Name| {
        crate::options::op_of(&ir.graph, n).is_some_and(|o| o.op_key == op_key || keeps(&o.op_key))
    };
    let node = ir.run.iter().find(ours).and_then(|n| ir.graph.nodes.get(n));
    node.map_or(vec![], |n| n.streams().into_iter().map(String::from).collect())
}

/// The earliest change of each input `tables` since catalog version `read` (F4); `None`: restart at
/// link 0 (another input changed, or a version is gone).
async fn changes(
    s: &Shared,
    (lease, ir): (&Lease, &LeaseIr),
    tables: &[String],
    read: u64,
) -> Result<Option<Vec<Change>>> {
    // A table whose rows the lease writes (a loop member's sibling) holds the loop's own rows, no
    // input change. A column or a value runs in the lease of the table it reads, not as its rows.
    let rows = ir.run.iter().filter(|n| !matches!(n, Name::Column { .. } | Name::Value(_)));
    let (own, mut out): (Vec<&str>, _) =
        (rows.filter_map(|n| fg_logic::loops::output_table(&ir.graph, n)).collect(), vec![]);
    for (i, name) in tables.iter().enumerate().filter(|(_, n)| !own.contains(&n.as_str())) {
        let Some(&(_, t, now)) = lease.heads.iter().find(|h| &h.0 == name) else { return Ok(None) };
        let now = match (now, i) {
            (Some(now), _) if now == read => continue,
            (Some(now), 0) => now,
            _ => return Ok(None),
        };
        let versions = s.catalog.versions(t).await?;
        let lance =
            |v| versions.iter().find(|x| x.version == v).map(|x| if x.lance == 0 { v } else { x.lance });
        let (Some(from), Some(to)) = (lance(read), lance(now)) else { return Ok(None) };
        let diff = fg_store::tables::version_diff(&s.store, t, from, to).await?;
        let producer = i as u32;
        out.extend(diff.deleted.into_iter().map(|d| Change { producer, at: d.1, deleted: true }));
        let mut at: Vec<Pos> = vec![];
        for f in diff.added {
            let first = fg_store::tables::take(&s.store, t, to, &[RowAddr::new(f, 0)], &["_pos"]).await?;
            let list = first.column(0).as_list_opt::<i32>().ok_or_else(|| Error::Corrupt("_pos".into()))?;
            at.extend(Pos::from_arrow(list)?);
        }
        out.extend(at.into_iter().min().map(|at| Change { producer, at, deleted: false }));
    }
    Ok(Some(out))
}

/// The coverage of what 1→N leases expanded whole, with their jobs, at the last version read live.
pub(crate) async fn expanded(
    catalog: &Catalog,
    done: &[(fg_model::ids::JobId, &fg_model::part::Expanded)],
) -> Result<Vec<fg_model::record::Coverage>> {
    let mut out = vec![];
    for (job, e) in done {
        let later = catalog.versions(e.table).await?.into_iter().filter(|v| v.lance > e.version);
        let lance = later.take_while(|v| v.job == Some(*job)).last().map_or(e.version, |v| v.lance);
        if lance == 0 {
            continue; // nothing of its input committed yet
        }
        let row = |&fragment| fg_model::record::Coverage {
            table_id: e.table,
            fragment,
            column_name: e.name.clone(),
            op_key: e.op_key,
            files_read: format!("v{lance}"),
            sample: None,
            recipe: e.recipe,
        };
        out.extend(e.fragments.iter().map(row));
    }
    Ok(out)
}

/// Whether stored view `t` holds its definition and read every version of its `inputs`: each one
/// committed since the job that wrote its last version started came from that job, read live.
pub(crate) async fn viewed(
    catalog: &Catalog,
    t: TableId,
    (sql, params): (&str, &str),
    inputs: Option<&std::collections::BTreeSet<String>>,
) -> Result<bool> {
    let definition =
        serde_json::to_string(&fg_store::classify::StoredView { sql: sql.into(), params: params.into() });
    let Some(last) = catalog.versions(t).await?.pop() else { return Ok(false) };
    let Some(job) = last.job else { return Ok(false) };
    let started = catalog.job(job).await?.and_then(|j| j.started);
    let (Some(started), true) = (started, catalog.table_row(t).await?.definition == definition.ok()) else {
        return Ok(false);
    };
    for name in inputs.into_iter().flatten() {
        let Some(input) = catalog.table_id(name).await? else { return Ok(false) };
        let later = catalog.versions(input).await?.into_iter().filter(|v| v.committed >= started);
        if later.into_iter().any(|v| v.job != Some(job)) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether every stored chain of `op_key` on `t` returned after reading each of `inputs` at its head
/// under the same `limit=` (streaming.md), reading live what its own job commits after.
pub(crate) async fn returned(
    catalog: &Catalog,
    (t, op_key, limit): (TableId, Key, Option<u64>),
    inputs: &[&str],
) -> Result<bool> {
    let mut heads = vec![];
    for name in inputs {
        let Some(input) = catalog.table_id(name).await? else { return Ok(false) };
        let Some(head) = catalog.head(input).await? else { return Ok(false) };
        heads.push((input, head));
    }
    let binds = vec![t.0.into(), op_key.to_string().into()];
    let mine = "table_id = ? AND op_key = ?";
    let chains =
        catalog.rows::<Chain>(Query { filter: Some(mine.into()), binds: binds.clone(), ..Query::default() });
    let last = format!(
        "call_key IN (SELECT call_key FROM chains WHERE {mine}) AND k + 1 = \
        (SELECT links FROM chains c WHERE c.call_key = links.call_key)"
    );
    let links = catalog.rows::<LinkRow>(Query { filter: Some(last), binds, ..Query::default() });
    let (chains, links) = futures::try_join!(chains, links)?;
    let last = |c: &Chain| links.iter().find(|l| l.call_key == c.call_key);
    let done = |c: &Chain| c.status == fg_model::record::ChainStatus::Returned && last(c).is_some();
    if chains.is_empty() || !chains.iter().all(done) {
        return Ok(false);
    }
    for (input, head) in heads {
        let behind: Vec<&LinkRow> =
            chains.iter().filter_map(last).filter(|l| l.read_version != head).collect();
        let Some(from) = behind.iter().map(|l| l.read_version).min() else { continue };
        let later = catalog.versions_after(input, from).await?;
        let live = |l: &&LinkRow| {
            let mut after = later.iter().filter(|v| v.version > l.read_version && v.version <= head);
            let all = l.read_version < head && after.clone().count() as u64 == head - l.read_version;
            all && after.all(|v| v.job == Some(l.job))
        };
        if !behind.iter().all(live) {
            return Ok(false);
        }
    }
    let mut jobs: Vec<_> = chains.iter().map(|c| c.job).collect();
    jobs.dedup(); // a repeat left over costs one more read
    for job in jobs {
        if self::limit(catalog, job).await? != limit {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The `limit=` job `job` ran under.
pub(crate) async fn limit(catalog: &Catalog, job: fg_model::ids::JobId) -> Result<Option<u64>> {
    let options = catalog.job(job).await?.map(|j| j.options).unwrap_or_default();
    Ok(serde_json::from_str::<fg_model::rpc::RunOptions>(&options).ok().and_then(|o| o.limit))
}

/// The key whose stored chains wrote each stream's or source's output (what `keep=` keeps).
pub(crate) async fn streamed_by(catalog: &Catalog, graph: &GraphSpec) -> Result<Vec<(Name, Key)>> {
    let mut out = vec![];
    for (name, node) in &graph.nodes {
        let (Name::Rows(_), Node::Rows { over: None, op, .. }) = (name, node) else { continue };
        let Some(table) = fg_logic::loops::output_table(graph, name) else { continue };
        let Some(t) = catalog.table_id(table).await? else { continue };
        let chains = format!("SELECT op_key FROM chains WHERE table_id = {} AND links > 0", t.0);
        let filter = format!("op_key <> ? AND op_key IN ({chains})");
        let binds = vec![op.op_key.to_string().into()];
        let ops = catalog.rows::<Op>(Query { filter: Some(filter), binds, ..Query::default() }).await?;
        out.extend(ops.last().map(|o| (name.clone(), o.op_key)));
    }
    Ok(out)
}

/// Per taken stream, the rows its lease's restarted chains' kept links wrote (`validate::ids`).
pub(crate) fn kept(s: &Shared, taken: &crate::intake::Taken) -> Vec<Vec<Loc>> {
    let fleet = s.fleet.lock().unwrap();
    let kept = |c: &ChainStart| {
        c.links.iter().take(c.from as usize).flat_map(|l| l.rows.clone()).collect::<Vec<_>>()
    };
    let lease = |g| fleet.leases.get(g).map(|h| h.lease.state.chains.iter().flat_map(kept).collect());
    taken.iter().map(|(id, _)| lease(&id.0).unwrap_or_default()).collect()
}
