//! Stored chains (core-model §5, F3): a round stores the chains and links its parts close, and a
//! lease starts each stored chain of its ops where the Decision pass says (`LeaseState.chains`).
//!
//! - An actor session is a chain too: `ActorOpen` runs it as a job of one lease, whose
//!   `region.session` ticket the client's `actor/` streams present.
//! - F4 here is per input table, not per position: a chain whose input heads moved since its last
//!   link's read version restarts from link 0 in its stored block (correct, not minimal).

use crate::Shared;
use fg_logic::decide::{self, Decision};
use fg_logic::ir::{GraphSpec, Name, Target};
use fg_model::fleet::{Chain, LinkRow};
use fg_model::ids::{JobId, Key, TableId};
use fg_model::lease::{ChainStart, Lease};
use fg_model::part::{LinkRecord, Part};
use fg_model::record::{ChainKind, Query, Time};
use fg_model::rpc::{ActorRoute, JobMeta, Submit};
use fg_model::{Error, Result};
use fg_store::records::pos_key;
use std::time::Duration;

/// The catalog rows of the chains and links `part` (of table `t`, for `job`) closes.
pub(crate) fn rows(t: TableId, job: JobId, part: &Part, now: Time) -> Result<(Vec<Chain>, Vec<LinkRow>)> {
    let chain = |c: &fg_model::part::ChainRecord| Chain {
        call_key: c.call_key,
        table_id: t,
        op_key: c.op_key,
        block: c.block,
        kind: c.kind,
        status: c.status,
        links: c.links,
        job,
        seed: c.seed as i64,
    };
    let json = |e: serde_json::Error| Error::Corrupt(format!("link record: {e}"));
    let link = |l: &LinkRecord| -> Result<LinkRow> {
        let read_end = l.reads.iter().filter_map(|r| r.hi.as_ref()).max().map(pos_key).unwrap_or_default();
        let (reads, rows) =
            (serde_json::to_string(&l.reads).map_err(json)?, serde_json::to_string(&l.rows).map_err(json)?);
        let (call_key, k, key, prev_state, state) = (l.call_key, l.k, l.key, l.prev_state, l.state.clone());
        let (input_digest, read_version, committed) = (l.input_digest, l.read_version, now);
        Ok(LinkRow {
            call_key,
            k,
            key,
            prev_state,
            state,
            input_digest,
            read_version,
            read_end,
            reads,
            rows,
            job,
            committed,
        })
    };
    Ok((part.chains.iter().map(chain).collect(), part.links.iter().map(link).collect::<Result<_>>()?))
}

fn record(l: LinkRow) -> Result<LinkRecord> {
    let json = |e: serde_json::Error| Error::Corrupt(format!("links row: {e}"));
    let (reads, rows) =
        (serde_json::from_str(&l.reads).map_err(json)?, serde_json::from_str(&l.rows).map_err(json)?);
    let (call_key, k, key, prev_state, state) = (l.call_key, l.k, l.key, l.prev_state, l.state);
    Ok(LinkRecord {
        call_key,
        k,
        key,
        prev_state,
        state,
        input_digest: l.input_digest,
        read_version: l.read_version,
        reads,
        rows,
    })
}

/// Where `lease` starts the stored chains of `op_keys` on its table: from the first link to
/// compute, with the stored links `k >= from - 1` and where the restart state sits.
pub(crate) async fn starts(s: &Shared, lease: &Lease, op_keys: &[Key]) -> Result<Vec<ChainStart>> {
    let t = lease.table;
    let by_table = |filter: &str, order: &str| Query {
        filter: Some(filter.into()),
        binds: vec![t.0.into()],
        order: Some(order.into()),
        ..Query::default()
    };
    let chains = s.catalog.rows::<Chain>(by_table("table_id = ?", "call_key")).await?;
    let chains: Vec<Chain> = chains.into_iter().filter(|c| op_keys.contains(&c.op_key)).collect();
    if chains.is_empty() {
        return Ok(vec![]);
    }
    let of_table = "call_key IN (SELECT call_key FROM chains WHERE table_id = ?)";
    let mut links = s.catalog.rows::<LinkRow>(by_table(of_table, "call_key, k")).await?;
    let inputs: Vec<Option<u64>> = lease.heads.iter().filter(|h| h.1 != t).map(|h| h.2).collect();
    let mut out = vec![];
    for c in chains {
        let split = links.partition_point(|l| l.call_key <= c.call_key);
        let mine: Vec<LinkRecord> =
            links.drain(..split).filter(|l| l.call_key == c.call_key).map(record).collect::<Result<_>>()?;
        let read = mine.last().map_or(0, |l| l.read_version);
        let changed = c.kind != ChainKind::Source && inputs.iter().any(|v| *v != Some(read));
        let refresh = lease.options.refresh.contains(&c.op_key);
        let stored = decide::Stored { status: c.status, links: &mine };
        let from = match changed {
            true => 0,
            false => match decide::chain(Some(stored), &[], false, refresh) {
                Decision::From(j) => j,
                Decision::Hit | Decision::Covered => mine.len() as u64,
            },
        };
        let links: Vec<LinkRecord> = mine.into_iter().filter(|l| l.k + 1 >= from).collect();
        let mut state_at = Vec::with_capacity(links.len());
        for l in &links {
            state_at.push(match &l.state {
                Some(hash) => s.blob_in(hash, Some(t)).await?,
                None => None,
            });
        }
        out.push(ChainStart { call_key: c.call_key, block: c.block, from, links, state_at });
    }
    Ok(out)
}

/// Records `keep=`: the new key of each kept op keeps the key that last wrote its output
/// (`outputs`), and every key that one kept, so the mapping persists into later runs.
pub(crate) async fn keep(
    catalog: &fg_store::catalog::Catalog,
    graph: &fg_logic::ir::GraphSpec,
    selection: &fg_logic::ir::Selection,
    opts: &fg_model::rpc::RunOptions,
    outputs: &std::collections::BTreeMap<fg_logic::ir::Name, Key>,
) -> Result<()> {
    use fg_logic::ir::Node;
    for name in &selection.run {
        let op = match graph.nodes.get(name) {
            Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => op,
            _ => continue,
        };
        let Some(&old) = outputs.get(name).filter(|k| **k != op.op_key && opts.keep.contains(&op.name))
        else {
            continue;
        };
        let keep =
            |kept_key| fg_model::fleet::Keep { op_key: op.op_key, kept_key, defined: crate::jobs::now() };
        let kept: Vec<_> = std::iter::once(old).chain(catalog.keeps(old).await?).map(keep).collect();
        catalog.put(&kept).await?;
    }
    Ok(())
}

/// The rows each `Slice` of an op the lease runs selects, as `LeaseOptions.slice`: the first
/// column of its SQL, as text.
pub(crate) async fn slices(
    store: &fg_store::objstore::Store,
    catalog: &fg_store::catalog::Catalog,
    slices: &[fg_model::rpc::Slice],
    graph: &fg_logic::ir::GraphSpec,
    names: &[fg_logic::ir::Name],
) -> Result<Vec<(Key, Vec<String>)>> {
    let mut out = vec![];
    for name in names {
        let op = match graph.nodes.get(name) {
            Some(
                fg_logic::ir::Node::Column { op, .. }
                | fg_logic::ir::Node::Rows { op, .. }
                | fg_logic::ir::Node::Value { op, .. },
            ) => op,
            _ => continue,
        };
        for slice in slices.iter().filter(|s| s.op == op.name) {
            let params = crate::control::params(&slice.params)?;
            let batches = fg_store::sql::query_with(store, catalog, &slice.sql, &params).await?;
            let mut values = vec![];
            for b in batches.iter().filter(|b| b.num_columns() > 0) {
                let text = lance::deps::datafusion::arrow::compute::cast(
                    b.column(0),
                    &arrow_schema::DataType::Utf8,
                )?;
                values.extend(
                    arrow_array::cast::AsArray::as_string::<i32>(&text).iter().flatten().map(String::from),
                );
            }
            out.push((op.op_key, values));
        }
    }
    Ok(out)
}

#[cfg(test)]
#[path = "tests/chains.rs"]
mod tests;

impl Shared {
    /// `ActorOpen` (contract/actors.md): runs actor `name` as a job whose one lease hosts it and
    /// writes its call log (table `name`), and answers where its node serves `actor/` streams.
    /// One handle drives an actor: while its session runs, another open is refused.
    pub(crate) async fn open_actor(
        self: &std::sync::Arc<Self>,
        name: &str,
        ir: &[u8],
        bundle: Option<String>,
    ) -> Result<ActorRoute, crate::jobs::ControlError> {
        if let Some(t) = self.catalog.table_id(name).await?
            && self.actor_route(t).is_some()
        {
            return Err(Error::Invalid(format!("actor {name} is driven by another handle")).into());
        }
        let mut graph = GraphSpec::decode(ir)?;
        if !graph.nodes.contains_key(&Name::Actor(name.to_owned())) {
            return Err(Error::Invalid(format!("actor {name}: the IR holds no actor of that name")).into());
        }
        graph.targets = [Target::Table(name.to_owned())].into();
        let meta = JobMeta { bundle, targets: vec![name.to_owned()], ..JobMeta::default() };
        let submit = Submit { ir: graph.encode(), options: Default::default(), workers: vec![], meta };
        let job = self.submit(&submit).await?;
        let t = self.table(name).await?;
        loop {
            if let Some(route) = self.actor_route(t) {
                return Ok(route);
            }
            let step = tokio::time::timeout(Duration::from_millis(10), self.jobs.wait(job)).await;
            if let Ok(status) = step {
                let why = status.and_then(|s| s.reason).unwrap_or_else(|| "its job ended".into());
                return Err(Error::Failed(format!("actor {name} did not start: {why}")).into());
            }
        }
    }

    /// `ActorStop`: waits until actor `name`'s session ended (its handle closed its stream, so
    /// the calls sent before are answered and logged).
    pub(crate) async fn stop_actor(&self, name: &str) -> Result<()> {
        let Some(t) = self.catalog.table_id(name).await? else { return Ok(()) };
        let job = {
            let fleet = self.fleet.lock().unwrap();
            let hosts = |h: &&crate::leases::Held| h.lease.table == t && h.lease.region.session.is_some();
            fleet.leases.values().find(hosts).map(|h| h.lease.job)
        };
        if let Some(job) = job {
            self.jobs.wait(job).await;
        }
        Ok(())
    }

    /// The route of the actor session writing table `t`: its node, data address, gen and ticket.
    fn actor_route(&self, t: TableId) -> Option<ActorRoute> {
        let fleet = self.fleet.lock().unwrap();
        let held = fleet.leases.values().find(|h| h.lease.table == t && h.lease.region.session.is_some())?;
        let (node, addr) = fleet.addr(held.node);
        let (generation, ticket) = (held.lease.generation, held.lease.region.session.clone()?);
        Some(ActorRoute { node, addr, generation, ticket })
    }
}

/// The ticket of a lease that hosts an actor (`names` runs one): what its `actor/` streams present.
pub(crate) fn ticket(names: &[Name]) -> Option<String> {
    names.iter().any(|n| matches!(n, Name::Actor(_))).then(|| fg_store::auth::random_hex(16))
}
