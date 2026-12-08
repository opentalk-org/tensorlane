//! Chain resume (F3/F4), stale chain replacement, and incremental view/`by=` cursors.

use crate::{Shared, catalog::Catalog, scan, sql_srv::classify};
use arrow_array::cast::AsArray;
use fg_logic::{
    chain::Change,
    decide::{self, Decision},
    ir::{LeaseIr, Name, Node},
};
use fg_model::{
    Error, Result,
    fleet::{Chain, LinkRow, Op},
    formats::Loc,
    ids::{JobId, Key, Pos, RowAddr, TableId},
    lease::{ChainStart, Lease},
    part::{ChainRecord, Expanded, LinkRecord},
    record::{ChainKind, ChainStatus, Coverage, JobState, Query, Time},
    wire::Work,
};
use std::collections::{BTreeMap, BTreeSet};

type Stale = (TableId, ChainRecord, Vec<Loc>);

fn stale_rec(c: &Chain, rows: Vec<Loc>) -> Stale {
    let (call_key, op_key, block, kind, status, seed) =
        (c.call_key, c.op_key, c.block, c.kind, c.status, c.seed as u64);
    (c.table_id, ChainRecord { call_key, op_key, block, kind, status, links: 0, seed }, rows)
}

/// Populates `lease.state.{stale, chains, view_since}` for a new lease of `names`.
pub(crate) async fn fill(
    s: &Shared,
    lease: &mut Lease,
    plan: &crate::facts::Plan,
    names: &[Name],
    op_keys: &[Key],
) -> Result<()> {
    lease.state.stale = stale(s, lease, op_keys).await?;
    let (chains, reset) = starts_in(s, lease, op_keys).await?;
    lease.state.chains = chains;
    lease.state.stale.extend(reset);
    for n in names {
        if let Name::View(v) = n
            && let Some(Node::View { sql, params }) = plan.graph.nodes.get(n)
        {
            let tid = lease.heads.iter().find(|h| h.0 == *v).map_or(lease.table, |h| h.1);
            let reads = plan.views.get(v);
            let is_col = |m: &Name| matches!(m, Name::Column { table, .. } if reads.is_some_and(|rs| rs.contains(table)));
            if lease.state.stale.is_empty() || !plan.selection.run.iter().any(is_col) {
                for vs in view_since(&s.catalog, tid, (sql, params), reads).await? {
                    if !lease.state.view_since.iter().any(|x| x.0 == vs.0) {
                        lease.state.view_since.push(vs);
                    }
                }
            }
        }
    }
    if lease.state.view_since.is_empty()
        && names.iter().all(|n| matches!(n, Name::Rows(_) | Name::Writer { .. }))
        && names.iter().filter(|n| matches!(n, Name::Rows(_))).count() == 1
        && let Some((op_key, input_name)) = names.iter().find_map(|n| match plan.graph.nodes.get(n) {
            Some(node @ Node::Rows { over: None, by: Some(_), op, .. }) if node.streams().len() == 1 => {
                Some((op.op_key, node.streams()[0]))
            }
            _ => None,
        })
        && lease.state.stale.is_empty()
        && !lease.options.refresh.contains(&op_key)
        && !lease.inputs.is_empty()
    {
        let args = (op_key, lease.options.limit);
        lease.state.view_since = by_since(&s.catalog, lease.table, args, input_name).await?;
    }
    Ok(())
}

/// Stored chains `lease`'s tables hold under superseded/unkept keys (replaced in rank 0).
pub(crate) async fn stale(s: &Shared, lease: &Lease, op_keys: &[Key]) -> Result<Vec<Stale>> {
    let writes = crate::facts::writes(lease);
    let ids = writes.iter().map(|t| t.0.to_string()).collect::<Vec<_>>().join(", ");
    if op_keys.is_empty() || lease.region.rank.is_some_and(|r| r.0 > 0) {
        return Ok(vec![]);
    }
    let q = |filter: String, binds| Query { filter: Some(filter), binds, ..Query::default() };
    let chains = format!("SELECT op_key FROM chains WHERE table_id IN ({ids}) AND links > 0");
    let ops = s.catalog.rows::<Op>(q(format!("op_key IN ({chains})"), vec![])).await?;
    let current: Vec<Key> =
        op_keys.iter().chain(lease.state.keeps.iter().flat_map(|k| &k.1)).copied().collect();
    let Work::Graph(ir) = &lease.work else { return Ok(vec![]) };
    let ir = LeaseIr::decode(ir)?;
    let named = ir.run.iter().filter_map(|n| crate::options::op_of(&ir.graph, n));
    let names: BTreeSet<&str> =
        named.filter(|o| op_keys.contains(&o.op_key)).map(|o| o.name.as_str()).collect();
    let old =
        |k: &Key| !current.contains(k) && ops.iter().any(|o| o.op_key == *k && names.contains(&*o.name));
    let all = s.catalog.rows::<Chain>(q(format!("table_id IN ({ids}) AND links > 0"), vec![])).await?;
    let reset = writes.len() > 1 && all.iter().any(|c| old(&c.op_key));
    let mut limits = BTreeMap::new();
    for c in all.iter().filter(|c| current.contains(&c.op_key)) {
        limits.insert(c.job, limit(&s.catalog, c.job).await?);
    }
    let resets = |c: &Chain| current.contains(&c.op_key) && (reset || limits[&c.job] != lease.options.limit);
    let mut out = vec![];
    for c in all.into_iter().filter(|c| old(&c.op_key) || resets(c)) {
        let links =
            s.catalog.rows::<LinkRow>(q("call_key = ?".into(), vec![c.call_key.to_string().into()])).await?;
        let mut rows = vec![];
        for l in links {
            let loc: Vec<Loc> =
                serde_json::from_str(&l.rows).map_err(|e| Error::Corrupt(format!("links row: {e}")))?;
            rows.extend(loc);
        }
        out.push(stale_rec(&c, rows));
    }
    Ok(out)
}

/// Where `lease` starts its non-stale stored chains of `op_keys`.
pub(crate) async fn starts(s: &Shared, lease: &Lease, op_keys: &[Key]) -> Result<Vec<ChainStart>> {
    Ok(starts_in(s, lease, op_keys).await?.0)
}

async fn starts_in(s: &Shared, lease: &Lease, op_keys: &[Key]) -> Result<(Vec<ChainStart>, Vec<Stale>)> {
    let ids = crate::facts::writes(lease).iter().map(|t| t.0.to_string()).collect::<Vec<_>>().join(", ");
    let by_t =
        |filter, order: &str| Query { filter: Some(filter), order: Some(order.into()), ..Query::default() };
    let chains = s.catalog.rows::<Chain>(by_t(format!("table_id IN ({ids})"), "call_key")).await?;
    let kept: Vec<Key> = lease.state.keeps.iter().flat_map(|k| k.1.iter().copied()).collect();
    let ours = |c: &Chain| {
        (op_keys.contains(&c.op_key) || kept.contains(&c.op_key))
            && !lease.state.stale.iter().any(|s| s.1.call_key == c.call_key)
    };
    let chains: Vec<_> = chains.into_iter().filter(ours).collect();
    if chains.is_empty() {
        return Ok((vec![], vec![]));
    }
    let of_t = format!("call_key IN (SELECT call_key FROM chains WHERE table_id IN ({ids}))");
    let mut links = s.catalog.rows::<LinkRow>(by_t(of_t, "call_key, k")).await?;
    let Work::Graph(ir) = &lease.work else { return Ok((vec![], vec![])) };
    let ir = LeaseIr::decode(ir)?;
    let (mut items, mut loop_reset) = (vec![], false);
    for c in chains {
        let split = links.partition_point(|l| l.call_key <= c.call_key);
        let mine: Vec<LinkRecord> = links
            .drain(..split)
            .filter(|l| l.call_key == c.call_key)
            .map(crate::chains::record)
            .collect::<Result<_>>()?;
        let (read, in_names) = (mine.last().map_or(0, |l| l.read_version), streams(&ir, lease, c.op_key));
        let is_live = |name: &String| {
            let edge = |h: &(_, TableId, _)| lease.inputs.iter().any(|i| i.table == h.1);
            lease.heads.iter().find(|h| &h.0 == name).is_some_and(edge)
                || ir.run.iter().any(|n| fg_logic::loops::output_table(&ir.graph, n) == Some(name.as_str()))
        };
        let ch = match c.kind {
            ChainKind::Source => Some(vec![]),
            _ => changes(s, (lease, &ir), &in_names, read).await?,
        };
        let (stored, refresh) =
            (decide::Stored { status: c.status, links: &mine }, lease.options.refresh.contains(&c.op_key));
        let mut from = match &ch {
            None => 0,
            Some(ch) => match decide::chain(Some(stored), ch, false, refresh) {
                Decision::From(j) => j,
                Decision::Hit | Decision::Covered => mine.len() as u64,
            },
        };
        if c.kind == ChainKind::Loop {
            let changed =
                !mine.is_empty() && (from < mine.len() as u64 || ch.as_ref().is_none_or(|v| !v.is_empty()));
            loop_reset |= refresh || changed;
        } else if c.status == ChainStatus::Returned
            && in_names.iter().any(is_live)
            && from == mine.len() as u64
        {
            from = 0;
        }
        let (call_key, block) = (c.call_key, c.block);
        items.push((c, ChainStart { call_key, block, from, links: mine }));
    }
    let (mut out, mut reset) = (vec![], vec![]);
    for (c, cs) in items {
        match loop_reset && c.kind == ChainKind::Loop {
            true => reset.push(stale_rec(&c, cs.links.into_iter().flat_map(|l| l.rows).collect())),
            false => out.push(cs),
        }
    }
    Ok((out, reset))
}

fn streams(ir: &LeaseIr, lease: &Lease, op_key: Key) -> Vec<String> {
    let keeps = |k: &Key| lease.state.keeps.iter().any(|(new, old)| *new == *k && old.contains(&op_key));
    let ours = |n: &&Name| {
        crate::options::op_of(&ir.graph, n).is_some_and(|o| o.op_key == op_key || keeps(&o.op_key))
    };
    let found = ir.run.iter().find(ours).and_then(|n| ir.graph.nodes.get(n));
    found.map_or(vec![], |n| n.streams().into_iter().map(String::from).collect())
}

async fn changes(
    s: &Shared,
    (lease, ir): (&Lease, &LeaseIr),
    tables: &[String],
    read: u64,
) -> Result<Option<Vec<Change>>> {
    let rows = ir.run.iter().filter(|n| !matches!(n, Name::Column { .. } | Name::Value(_)));
    let (own, mut out): (Vec<&str>, _) =
        (rows.filter_map(|n| fg_logic::loops::output_table(&ir.graph, n)).collect(), vec![]);
    let first = tables.iter().position(|n| !own.contains(&n.as_str()));
    for (i, name) in tables.iter().enumerate().filter(|(_, n)| !own.contains(&n.as_str())) {
        let Some(&(_, t, now)) = lease.heads.iter().find(|h| &h.0 == name) else { return Ok(None) };
        let now = match (now, i) {
            (Some(now), _) if now == read => continue,
            (Some(now), _) if Some(i) == first => now,
            _ => return Ok(None),
        };
        let versions = s.catalog.versions(t).await?;
        let lance =
            |v| versions.iter().find(|x| x.version == v).map(|x| if x.lance == 0 { v } else { x.lance });
        let (Some(from), Some(to)) = (lance(read), lance(now)) else { return Ok(None) };
        if from == to {
            return Ok(None);
        }
        let diff = scan::version_diff(&s.store, t, from, to).await?;
        let producer = i as u32;
        out.extend(diff.deleted.into_iter().map(|d| Change { producer, at: d.1, deleted: true }));
        let mut at: Vec<Pos> = vec![];
        for f in diff.added {
            let first = scan::take(&s.store, t, to, &[RowAddr::new(f, 0)], &["_pos"]).await?;
            let list = first.column(0).as_list_opt::<i32>().ok_or_else(|| Error::Corrupt("_pos".into()))?;
            at.extend(Pos::from_arrow(list)?);
        }
        out.extend(at.into_iter().min().map(|at| Change { producer, at, deleted: false }));
    }
    Ok(Some(out))
}

/// Coverage of what 1→N leases expanded whole at the last version read live.
pub(crate) async fn expanded(catalog: &Catalog, done: &[(JobId, &Expanded)]) -> Result<Vec<Coverage>> {
    let mut out = vec![];
    for (job, e) in done {
        let vs = catalog.versions(e.table).await?;
        let later = vs.iter().filter(|v| v.lance > e.version);
        let lance = later.take_while(|v| v.job == Some(*job)).last().map_or(e.version, |v| v.lance);
        if lance == 0 {
            continue;
        }
        let ver = vs.iter().filter(|v| v.lance <= lance).map(|v| v.version).max().unwrap_or(lance);
        let row = |&fragment| Coverage {
            table_id: e.table,
            fragment,
            column_name: e.name.clone(),
            op_key: e.op_key,
            files_read: format!("v{lance}:{ver}"),
            sample: None,
            recipe: e.recipe,
        };
        out.extend(e.fragments.iter().map(row));
    }
    Ok(out)
}

async fn view_last(cat: &Catalog, t: TableId, (sql, params): (&str, &str)) -> Result<Option<(JobId, Time)>> {
    let def = serde_json::to_string(&classify::StoredView { sql: sql.into(), params: params.into() });
    let Some(job) = cat.versions(t).await?.pop().and_then(|v| v.job) else { return Ok(None) };
    let started = cat.job(job).await?.and_then(|j| j.started);
    let same = cat.table_row(t).await.ok().and_then(|r| r.definition) == def.ok();
    Ok(started.filter(|_| same).map(|s| (job, s)))
}

/// Whether stored view `t` holds its definition and reflects every version of `inputs`.
pub(crate) async fn viewed(
    catalog: &Catalog,
    t: TableId,
    spec: (&str, &str),
    inputs: Option<&BTreeSet<String>>,
) -> Result<bool> {
    let Some((job, started)) = view_last(catalog, t, spec).await? else { return Ok(false) };
    for name in inputs.into_iter().flatten() {
        let Some(input) = catalog.table_id(name).await? else { return Ok(false) };
        if catalog.versions(input).await?.into_iter().any(|v| v.committed >= started && v.job != Some(job)) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// `(input, version, lance)` already reflected in stored view `t`, or empty if it must rebuild whole.
pub(crate) async fn view_since(
    catalog: &Catalog,
    t: TableId,
    spec: (&str, &str),
    inputs: Option<&BTreeSet<String>>,
) -> Result<Vec<(TableId, u64, u64)>> {
    let Some((job, started)) = view_last(catalog, t, spec).await? else { return Ok(vec![]) };
    let mut since = vec![];
    for name in inputs.into_iter().flatten() {
        let Some(input) = catalog.table_id(name).await? else { return Ok(vec![]) };
        let vs = catalog.versions(input).await?;
        let Some(v) = vs.into_iter().rfind(|v| v.committed < started || v.job == Some(job)) else {
            return Ok(vec![]);
        };
        since.push((input, v.version, v.lance));
    }
    Ok(since)
}

/// Incremental cursor for a `by=` table whose last succeeded run has all chains `Returned`.
pub(crate) async fn by_since(
    catalog: &Catalog,
    t: TableId,
    (op_key, lim): (Key, Option<u64>),
    input_name: &str,
) -> Result<Vec<(TableId, u64, u64)>> {
    let q = Query {
        filter: Some("table_id = ? AND op_key = ?".into()),
        binds: vec![t.0.into(), op_key.to_string().into()],
        ..Query::default()
    };
    let chains = catalog.rows::<Chain>(q).await?;
    if chains.is_empty() || !chains.iter().all(|c| c.status == ChainStatus::Returned) {
        return Ok(vec![]);
    }
    let Some(job_id) = chains.iter().map(|c| c.job).max() else { return Ok(vec![]) };
    let job = catalog.job(job_id).await?.filter(|j| j.status == JobState::Succeeded);
    let Some(started) = job.and_then(|j| j.started) else { return Ok(vec![]) };
    if limit(catalog, job_id).await? != lim
        || catalog.versions(t).await?.iter().any(|v| v.committed >= started && v.job.is_none())
    {
        return Ok(vec![]);
    }
    let Some(input) = catalog.table_id(input_name).await? else { return Ok(vec![]) };
    let vs = catalog.versions(input).await?;
    if vs.iter().any(|v| v.committed >= started && v.job != Some(job_id)) {
        return Ok(vec![]);
    }
    let Some(head) = vs.last() else { return Ok(vec![]) };
    Ok(vec![(input, head.version, if head.lance == 0 { head.version } else { head.lance })])
}

/// Whether every stored chain of `op_key` on `t` returned after reading `inputs` at head under `limit`.
pub(crate) async fn returned(
    catalog: &Catalog,
    (t, op_key, lim): (TableId, Key, Option<u64>),
    inputs: &[&str],
) -> Result<bool> {
    let mut heads = vec![];
    for name in inputs {
        let Some(input) = catalog.table_id(name).await? else { return Ok(false) };
        let Some(head) = catalog.head(input).await? else { return Ok(false) };
        heads.push((input, head));
    }
    let (binds, mine) = (vec![t.0.into(), op_key.to_string().into()], "table_id = ? AND op_key = ?");
    let last_sql = format!(
        "call_key IN (SELECT call_key FROM chains WHERE {mine}) AND k + 1 = \
        (SELECT links FROM chains c WHERE c.call_key = links.call_key)"
    );
    let (chains, links) = futures::try_join!(
        catalog.rows::<Chain>(Query { filter: Some(mine.into()), binds: binds.clone(), ..Query::default() }),
        catalog.rows::<LinkRow>(Query { filter: Some(last_sql), binds, ..Query::default() }),
    )?;
    let last = |c: &Chain| links.iter().find(|l| l.call_key == c.call_key);
    if chains.is_empty() || !chains.iter().all(|c| c.status == ChainStatus::Returned && last(c).is_some()) {
        return Ok(false);
    }
    for (input, head) in heads {
        let behind: Vec<_> = chains.iter().filter_map(last).filter(|l| l.read_version != head).collect();
        let Some(from) = behind.iter().map(|l| l.read_version).min() else { continue };
        let later = catalog.versions_after(input, from).await?;
        let live = |l: &&LinkRow| {
            let mut after = later.iter().filter(|v| v.version > l.read_version && v.version <= head);
            l.read_version < head
                && after.clone().count() as u64 == head - l.read_version
                && after.all(|v| v.job == Some(l.job))
        };
        if !behind.iter().all(live) {
            return Ok(false);
        }
    }
    for job in chains.iter().map(|c| c.job).collect::<BTreeSet<_>>() {
        if limit(catalog, job).await? != lim {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) async fn limit(catalog: &Catalog, job: JobId) -> Result<Option<u64>> {
    let opts = catalog.job(job).await?.map(|j| j.options).unwrap_or_default();
    Ok(serde_json::from_str::<fg_model::rpc::RunOptions>(&opts).ok().and_then(|o| o.limit))
}

pub(crate) fn kept(s: &Shared, taken: &crate::intake::Taken) -> Vec<Vec<Loc>> {
    let fleet = s.fleet.lock().unwrap();
    let kept = |c: &ChainStart| {
        c.links.iter().take(c.from as usize).flat_map(|l| l.rows.clone()).collect::<Vec<_>>()
    };
    let lease = |g| fleet.leases.get(g).map(|h| h.lease.state.chains.iter().flat_map(kept).collect());
    taken.iter().map(|(id, _)| lease(&id.0).unwrap_or_default()).collect()
}
