//! Stored chains (core-model §5, F3): a round stores the chains and links its parts close, and a
//! lease starts each stored chain of its ops where the Decision pass says (`LeaseState.chains`).
//!
//! - An actor session is a chain too: `ActorOpen` runs it as a job of one lease, whose
//!   `region.session` ticket the client's `actor/` streams present.
//! - Where a lease's stored chains resume, and which are stale, is `resume.rs`.
//! - Blobs are found in packs (`blobs_in`), which also serves a client's `GetBlob` and `blob/` streams
//!   (`serve_blobs`), answered as a node answers its peers.
//! - `run(..., blobs=)` sends its files (the bundle) as request rows `hash`, `bytes`: each blob not
//!   stored yet becomes a pack of its own with a `packs` row (no table), so GC keeps it and a lease's
//!   `Env.bundle_at` points at it.

use crate::Shared;
use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch, cast::AsArray};
use fg_link::Stream;
use fg_logic::ir::{GraphSpec, Name, Target};
use fg_model::fleet::{Chain, LinkRow};
use fg_model::ids::{JobId, TableId};
use fg_model::part::{LinkRecord, Part};
use fg_model::record::{Query, Time};
use fg_model::rpc::{ActorRoute, JobMeta, Submit};
use fg_model::wire::{BlobGet, BlobInfo, Mark, Msg};
use fg_model::{Error, Result};
use fg_store::records::pos_key;
use std::sync::Arc;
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

pub(crate) fn record(l: LinkRow) -> Result<LinkRecord> {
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

/// Client blob locations kept in memory; a rerun's bundle is found without a store read.
const BLOBS: usize = 1024;

/// Which packs `Shared::blobs_in` searches.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Packs {
    /// The client's (no table), as a run's bundle.
    Client,
    Of(TableId),
    Any,
}

impl Shared {
    /// Where blob `hash` sits among the client packs (no table), newest first.
    pub(crate) async fn blob_at(&self, hash: &str) -> Result<Option<[u8; 16]>> {
        Ok(self.blobs_in(&[hash], Packs::Client).await?.pop().flatten())
    }

    pub(crate) fn forget_blob(&self, hash: &str) {
        self.blobs.lock().unwrap().remove(hash);
    }

    pub(crate) fn remember_blob(&self, hash: &str, at: [u8; 16]) {
        let mut known = self.blobs.lock().unwrap();
        if known.len() >= BLOBS {
            known.clear();
        }
        known.insert(hash.to_owned(), at);
    }

    /// `rows` with each blob cell (`formats::is_blob`) that names no pack located among the
    /// client packs, so a node reads it in one ranged GET.
    pub(crate) async fn located(&self, rows: RecordBatch) -> Result<RecordBatch> {
        let mut columns = rows.columns().to_vec();
        for c in &mut columns {
            let Some(s) = c.as_struct_opt().filter(|s| fg_model::formats::is_blob(s.fields())) else {
                continue;
            };
            let (hashes, ats) = (s.column(0).as_string::<i32>(), s.column(2).as_fixed_size_binary());
            let missing: Vec<&str> = (0..s.len())
                .filter(|i| ats.is_null(*i) && hashes.is_valid(*i))
                .map(|i| hashes.value(i))
                .collect();
            let mut found = self.blobs_in(&missing, Packs::Client).await?.into_iter();
            let mut at = arrow_array::builder::FixedSizeBinaryBuilder::with_capacity(s.len(), 16);
            for i in 0..s.len() {
                let a = match (ats.is_valid(i), hashes.is_valid(i)) {
                    (true, _) => Some(ats.value(i).try_into().expect("16 bytes")),
                    (false, true) => found.next().flatten(),
                    (false, false) => None,
                };
                match a {
                    Some(a) => at.append_value(a)?,
                    None => at.append_null(),
                }
            }
            let parts: Vec<arrow_array::ArrayRef> =
                vec![s.column(0).clone(), s.column(1).clone(), Arc::new(at.finish())];
            *c = Arc::new(arrow_array::StructArray::try_new(s.fields().clone(), parts, s.nulls().cloned())?);
        }
        Ok(RecordBatch::try_new(rows.schema(), columns)?)
    }

    /// Where each of `hashes` sits among `packs`, newest first: one pack scan and one lookup for
    /// those not remembered.
    pub(crate) async fn blobs_in(&self, hashes: &[&str], packs: Packs) -> Result<Vec<Option<[u8; 16]>>> {
        let known: Vec<Option<[u8; 16]>> =
            hashes.iter().map(|h| self.blobs.lock().unwrap().get(*h).copied()).collect();
        let missing: Vec<&str> =
            hashes.iter().zip(&known).filter(|(_, k)| k.is_none()).map(|(h, _)| *h).collect();
        if missing.is_empty() {
            return Ok(known);
        }
        let filter = match packs {
            Packs::Client => Some("table_id IS NULL".into()),
            Packs::Of(t) => Some(format!("table_id = {}", t.0)),
            Packs::Any => None,
        };
        let q = Query { filter, order: Some("id DESC".into()), ..Query::default() };
        let packs = self.catalog.rows::<fg_model::fleet::Pack>(q).await?;
        let run = |p: &fg_model::fleet::Pack| {
            fg_store::blobs::run(&fg_model::part::PackFile {
                id: p.id,
                size: p.size,
                tail: p.tail_start..p.tail_end,
            })
        };
        let runs: Vec<_> = packs.iter().map(run).collect();
        if runs.is_empty() {
            return Ok(known);
        }
        let keys = missing.iter().map(|h| fg_store::blobs::key(h)).collect::<Result<Vec<_>>>()?;
        let mut found = fg_store::blobs::locate(&self.store, &runs, &keys).await?.into_iter().zip(missing);
        let fill = |k: Option<[u8; 16]>| {
            k.or_else(|| {
                let (span, hash) = found.next()?;
                let at = span.map(fg_model::formats::blob_at);
                at.inspect(|at| self.remember_blob(hash, *at))
            })
        };
        Ok(known.into_iter().map(fill).collect())
    }

    /// `GetBlob`: where blob `hash` sits in any pack, and its length.
    pub(crate) async fn blob_info(&self, hash: &str) -> Result<BlobInfo> {
        let at = self.blobs_in(&[hash], Packs::Any).await?.pop().flatten();
        let at = at.ok_or_else(|| Error::NotFound(format!("blob {hash}")))?;
        Ok(BlobInfo { hash: hash.into(), at, len: fg_model::formats::blob_span(&at).len })
    }
}

/// A client's `blob/<n>` stream: each `BlobGet` gets `BlobInfo`, the range in `Batch [data]`
/// pieces of at most 1 MiB, then `Mark::End`; a failure ends the stream with `Failed`.
pub(crate) async fn serve_blobs(s: &Shared, stream: &Stream) {
    let piece = |b: &[u8]| {
        RecordBatch::try_from_iter([("data", Arc::new(BinaryArray::from_vec(vec![b])) as ArrayRef)])
    };
    let serve = async |get: BlobGet| -> Result<()> {
        let at = match get.at {
            Some(at) => at,
            None => s.blob_info(&get.hash).await?.at,
        };
        let span = fg_model::formats::blob_span(&at);
        stream.send(Msg::BlobInfo(BlobInfo { hash: get.hash, at, len: span.len })).await?;
        let (mut from, end) = (get.range.start.min(span.len), get.range.end.min(span.len));
        while from < end {
            let to = (from + (1 << 20)).min(end);
            stream.send(Msg::Batch(piece(&fg_store::blobs::read(&s.store, span, from..to).await?)?)).await?;
            from = to;
        }
        stream.send(Msg::Mark(Mark::End)).await
    };
    while let Ok(Some(msg)) = stream.recv().await {
        let done = match msg {
            Msg::BlobGet(get) => serve(get).await,
            _ => Err(Error::Invalid("blob streams take BlobGet".into())),
        };
        if let Err(e) = done {
            return drop(stream.send(Msg::Failed(e.failure())).await);
        }
    }
}

impl Shared {
    /// `ActorOpen` (contract/actors.md): runs actor `name` as a job whose one lease hosts it and
    /// writes its call log (table `name`), under the handle's `workers`, and answers where its node
    /// serves `actor/` streams.
    /// One handle drives an actor: while its session runs, another open is refused.
    pub(crate) async fn open_actor(
        self: &std::sync::Arc<Self>,
        name: &str,
        ir: &[u8],
        bundle: Option<String>,
        workers: Vec<fg_model::rpc::WorkerDef>,
    ) -> Result<Vec<ActorRoute>, crate::jobs::ControlError> {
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
        let submit = Submit { ir: graph.encode(), options: Default::default(), workers, meta };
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

    /// The routes of the actor session writing table `t`, by rank, once every rank is held: each
    /// one's node, data address, gen and ticket.
    fn actor_route(&self, t: TableId) -> Option<Vec<ActorRoute>> {
        let fleet = self.fleet.lock().unwrap();
        let session = |h: &&crate::leases::Held| h.lease.table == t && h.lease.region.session.is_some();
        let mut held: Vec<_> = fleet.leases.values().filter(session).collect();
        held.sort_by_key(|h| h.lease.region.rank);
        let world = held.first()?.lease.region.rank.map_or(1, |r| r.1) as usize;
        let route = |h: &&crate::leases::Held| {
            let (node, addr) = fleet.addr(h.node);
            let (generation, ticket) = (h.lease.generation, h.lease.region.session.clone()?);
            Some(ActorRoute { node, addr, generation, ticket })
        };
        (held.len() == world).then(|| held.iter().map(route).collect()).flatten()
    }
}

/// The ticket of a lease that hosts an actor (`names` runs one): what its `actor/` streams present.
pub(crate) fn ticket(names: &[Name]) -> Option<String> {
    names.iter().any(|n| matches!(n, Name::Actor(_))).then(|| fg_store::auth::random_hex(16))
}

#[cfg(test)]
#[path = "tests/chains.rs"]
mod tests;
