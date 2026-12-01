//! Stored chains (core-model §5, F3): a round stores the chains and links its parts close, and a
//! lease starts each stored chain of its ops where the Decision pass says (`LeaseState.chains`).
//!
//! - An actor session is a chain too: `ActorOpen` runs it as a job of one lease, whose
//!   `region.session` ticket the client's `actor/` streams present.
//! - F4 here is per input table, not per position: a chain whose input heads moved since its last
//!   link's read version restarts from link 0 in its stored block (correct, not minimal).
//! - Blobs are found in packs (`blobs_in`), which also serves a client's `GetBlob` and `blob/` streams
//!   (`serve_blobs`), answered as a node answers its peers.
//! - `run(..., blobs=)` sends its files (the bundle) as request rows `hash`, `bytes`: each blob not
//!   stored yet becomes a pack of its own with a `packs` row (no table), so GC keeps it and a lease's
//!   `Env.bundle_at` points at it.

use crate::Shared;
use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch, cast::AsArray};
use fg_link::Stream;
use fg_logic::decide::{self, Decision};
use fg_logic::ir::{GraphSpec, Name, Target};
use fg_model::fleet::{Chain, LinkRow};
use fg_model::ids::{JobId, Key, TableId};
use fg_model::lease::{ChainStart, Lease};

/// How many blobs `Shared::carry` keeps.
const CARRIED: usize = 8;
use fg_model::part::{LinkRecord, Part};
use fg_model::record::{ChainKind, Query, Time};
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
    /// Stores the blobs of a run's request rows (`hash` text, `bytes` binary) that no pack holds.
    pub(crate) async fn put_blobs(&self, rows: &[RecordBatch]) -> Result<()> {
        use fg_deps_dylib::fg_deps::bytes::Bytes;
        use fg_store::blobs::{self, PackWriter};
        for b in rows.iter().filter(|b| b.num_rows() > 0) {
            let hashes = b.column_by_name("hash").and_then(|c| c.as_string_opt::<i32>());
            let bytes = b.column_by_name("bytes").and_then(|c| c.as_binary_opt::<i64>());
            let (Some(hashes), Some(bytes)) = (hashes, bytes) else {
                return Err(Error::Invalid(
                    "run blobs are rows of `hash` utf8 and `bytes` large_binary".into(),
                ));
            };
            for (hash, data) in hashes.iter().zip(bytes.iter()) {
                let (Some(hash), Some(data)) = (hash, data) else { continue };
                if blobs::hash(data) != hash {
                    return Err(Error::Invalid(format!("blob {hash} does not hash to its name")));
                }
                self.carry(hash, data);
                if self.blob_at(hash).await?.is_some() {
                    continue;
                }
                let id = fg_model::ids::FileId(self.blocks.files(1).await?.start);
                let mut pack = PackWriter::new(id);
                pack.push(blobs::key(hash)?, Bytes::copy_from_slice(data));
                let p = pack.finish(&self.store).await?;
                let (size, tail_start, tail_end) = (p.size, p.tail.start, p.tail.end);
                let row =
                    fg_model::fleet::Pack { id, table_id: None, size, tail_start, tail_end, version: 0 };
                crate::blocks::defer(
                    self,
                    vec![(fg_store::reconcile::PROJECT, fg_store::reconcile::CatalogEdit::Pack(row))],
                )
                .await?;
                let span = fg_model::formats::Span { pack: id, off: 0, len: data.len() as u64 };
                self.remember_blob(hash, fg_model::formats::blob_at(span));
            }
        }
        Ok(())
    }

    /// Where blob `hash` sits among the client packs (no table), newest first.
    pub(crate) async fn blob_at(&self, hash: &str) -> Result<Option<[u8; 16]>> {
        Ok(self.blobs_in(&[hash], Packs::Client).await?.pop().flatten())
    }

    /// Keeps blob `hash` for the leases that run it, the last `CARRIED` of at most 1 MiB.
    fn carry(&self, hash: &str, data: &[u8]) {
        let mut carried = self.carried.lock().unwrap();
        if data.len() <= 1 << 20 && !carried.iter().any(|(h, ..)| h == hash) {
            carried.truncate(CARRIED - 1);
            carried.push_front((hash.to_owned(), data.to_vec(), Default::default()));
        }
    }

    /// The bytes of blob `hash` for node `to`, once per node, when this coordinator holds them.
    pub(crate) fn carried(&self, hash: &str, to: u64) -> Option<Vec<u8>> {
        let mut carried = self.carried.lock().unwrap();
        let (_, bytes, sent) = carried.iter_mut().find(|(h, ..)| h == hash)?;
        sent.insert(to).then(|| bytes.clone())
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

/// Where `lease` starts the stored chains of `op_keys` on the tables it writes: from the first
/// link to compute, with the stored links `k >= from - 1` and where each link's state sits (one
/// pack lookup per table).
pub(crate) async fn starts(s: &Shared, lease: &Lease, op_keys: &[Key]) -> Result<Vec<ChainStart>> {
    let tables = crate::facts::writes(lease);
    let ids = tables.iter().map(|t| t.0.to_string()).collect::<Vec<_>>().join(", ");
    let by_table = |filter: String, order: &str| Query {
        filter: Some(filter),
        order: Some(order.into()),
        ..Query::default()
    };
    let chains = s.catalog.rows::<Chain>(by_table(format!("table_id IN ({ids})"), "call_key")).await?;
    let chains: Vec<Chain> = chains.into_iter().filter(|c| op_keys.contains(&c.op_key)).collect();
    if chains.is_empty() {
        return Ok(vec![]);
    }
    let of_table = format!("call_key IN (SELECT call_key FROM chains WHERE table_id IN ({ids}))");
    let mut links = s.catalog.rows::<LinkRow>(by_table(of_table, "call_key, k")).await?;
    let inputs: Vec<Option<u64>> =
        lease.heads.iter().filter(|h| !tables.contains(&h.1)).map(|h| h.2).collect();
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
        let hashes: Vec<&str> = links.iter().filter_map(|l| l.state.as_deref()).collect();
        let mut at = s.blobs_in(&hashes, Packs::Of(c.table_id)).await?.into_iter();
        let state_at = links.iter().map(|l| l.state.as_ref().and_then(|_| at.next().flatten())).collect();
        out.push(ChainStart { call_key: c.call_key, block: c.block, from, links, state_at });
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
