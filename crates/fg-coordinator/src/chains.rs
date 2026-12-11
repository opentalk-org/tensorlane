//! Stored chains, actor sessions, and blob pack storage/serving.
use crate::{
    Shared, blobs,
    catalog_put::{CatalogEdit, PROJECT},
    rows::{blob_rows, pack_row},
    tables::pos_key,
};
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use fg_deps_dylib::fg_deps::bytes::Bytes;
use fg_logic::ir::{GraphSpec, Name, Target};
use fg_model::{
    Error, Result,
    fleet::{Chain, LinkRow},
    formats::{Span, blob_at},
    ids::{FileId, GenId, JobId, TableId},
    lease::Base64,
    part::{LinkRecord, PackFile, Part},
    record::{Query, Time},
    rpc::{ActorRoute, JobMeta, Submit},
    wire::{self, BlobInfo},
};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
const BLOBS: usize = 1024;
const CARRIED: usize = 8;
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Pack {
    Stored,
    Owed(Option<GenId>),
}
/// The catalog rows of the chains and links `part` (of `owner_edge`, for `job`) closes.
pub(crate) fn rows(
    owner_edge: String,
    job: JobId,
    part: &Part,
    now: Time,
) -> Result<(Vec<Chain>, Vec<LinkRow>)> {
    let chain = |c: &fg_model::part::ChainRecord| Chain {
        call_key: c.call_key,
        owner_edge: owner_edge.clone(),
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
        let (state_at, input_digest, read_version, committed) =
            (l.state_at.map(fg_model::ids::Key), l.input_digest, l.read_version, now);
        Ok(LinkRow {
            call_key,
            k,
            key,
            prev_state,
            state,
            state_at,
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
    let (state_at, input_digest, read_version) = (l.state_at.map(|k| k.0), l.input_digest, l.read_version);
    Ok(LinkRecord { call_key, k, key, prev_state, state, state_at, input_digest, read_version, reads, rows })
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Packs {
    Client,
    Any,
}

impl Shared {
    pub(crate) async fn blob_at(&self, hash: &str) -> Result<Option<[u8; 16]>> {
        Ok(self.blobs_in(&[hash], Packs::Client).await?.pop().flatten())
    }

    pub(crate) fn remember_blob(&self, hash: &str, at: [u8; 16]) {
        let mut known = self.blobs.lock().unwrap();
        if known.len() >= BLOBS {
            known.clear();
        }
        known.insert(hash.to_owned(), at);
    }

    pub(crate) async fn put_blobs(&self, rows: &[RecordBatch], carry: bool) -> Result<()> {
        let (mut todo, mut seen) = (vec![], BTreeSet::new());
        for (hash, data) in blob_rows(rows)? {
            if !seen.insert(hash) {
                continue;
            }
            let stored = self.blob_at(hash).await?.is_some();
            if !(carry && self.carry(hash, data, stored)) && !stored {
                todo.push((hash, data));
            }
        }
        if todo.is_empty() { Ok(()) } else { self.upload_packs(todo).await }
    }

    async fn upload_packs(&self, blobs: Vec<(&str, &[u8])>) -> Result<()> {
        let mut id = FileId(self.blocks.files(1).await?.start);
        let (mut pack, mut spans, mut edits, mut done) = (blobs::PackWriter::new(id), vec![], vec![], vec![]);
        for (hash, data) in blobs {
            let (k, bytes, len) = (blobs::key(hash)?, Bytes::copy_from_slice(data), data.len() as u64);
            let off = pack.len() as u64;
            if let Some(bytes) = pack.push(k, bytes) {
                edits.push((PROJECT, CatalogEdit::Pack(pack_row(None, &pack.finish(&self.store).await?))));
                done.extend(std::mem::take(&mut spans));
                id = FileId(self.blocks.files(1).await?.start);
                pack = blobs::PackWriter::new(id);
                pack.push(k, bytes);
                spans.push((hash, Span { pack: id, off: 0, len }));
            } else {
                spans.push((hash, Span { pack: id, off, len }));
            }
        }
        if !pack.is_empty() {
            edits.push((PROJECT, CatalogEdit::Pack(pack_row(None, &pack.finish(&self.store).await?))));
            done.extend(spans);
        }
        crate::blocks::defer(self, edits).await?;
        done.into_iter().for_each(|(h, s)| self.remember_blob(h, blob_at(s)));
        Ok(())
    }

    fn carry(&self, hash: &str, data: &[u8], stored: bool) -> bool {
        let mut carried = self.carried.lock().unwrap();
        if data.len() <= 1 << 20 && !carried.iter().any(|(h, ..)| h == hash) {
            while carried.len() >= CARRIED
                && let Some(i) = carried.iter().rposition(|c| c.3 == Pack::Stored)
            {
                carried.remove(i);
            }
            carried.push_front((hash.to_owned(), data.to_vec(), Default::default(), Pack::Owed(None)));
        }
        for (.., pack) in carried.iter_mut().filter(|(h, ..)| h == hash) {
            *pack = match (stored, *pack) {
                (true, _) => Pack::Stored,
                (false, Pack::Stored) => Pack::Owed(None),
                (false, owed) => owed,
            };
        }
        data.len() <= 1 << 20
    }

    pub(crate) fn carried(&self, hash: &str, to: u64, g: GenId, located: bool) -> Option<wire::Carried> {
        let mut carried = self.carried.lock().unwrap();
        let (_, bytes, sent, pack) = carried.iter_mut().find(|(h, ..)| h == hash)?;
        let live = |o: GenId| o != g && self.fleet.lock().unwrap().leases.contains_key(&o);
        if let Pack::Owed(owner) = pack
            && !owner.is_some_and(live)
        {
            (*owner, _) = (Some(g), sent.insert(to));
            return Some(wire::Carried::Put(Base64(bytes.clone())));
        }
        (sent.insert(to) || !located).then(|| wire::Carried::Read(Base64(bytes.clone())))
    }

    pub(crate) async fn store_owed(&self, hash: Option<&str>) -> Result<()> {
        let owed = |c: &&crate::Carried| Some(c.0.as_str()) == hash && matches!(c.3, Pack::Owed(_));
        let found = self.carried.lock().unwrap().iter().find(owed).map(|c| (c.0.clone(), c.1.clone()));
        if let Some((hash, data)) = found {
            self.upload_packs(vec![(&hash, &data)]).await?;
            self.carried.lock().unwrap().iter_mut().filter(|c| c.0 == hash).for_each(|c| c.3 = Pack::Stored);
        }
        Ok(())
    }

    pub(crate) fn bundle_stored(&self, g: GenId, pack: FileId) {
        for c in self.carried.lock().unwrap().iter_mut().filter(|c| c.3 == Pack::Owed(Some(g))) {
            c.3 = Pack::Stored;
            self.remember_blob(&c.0, blob_at(Span { pack, off: 0, len: c.1.len() as u64 }));
        }
    }

    pub(crate) async fn located(&self, rows: RecordBatch) -> Result<RecordBatch> {
        let mut missing = vec![];
        for c in rows.columns() {
            collect_unlocated(c, &mut missing);
        }
        if missing.is_empty() {
            return Ok(rows);
        }
        let mut found = self.blobs_in(&missing, Packs::Client).await?.into_iter();
        let mut columns = rows.columns().to_vec();
        for c in &mut columns {
            *c = fill_located(c, &mut found)?;
        }
        Ok(RecordBatch::try_new(rows.schema(), columns)?)
    }

    pub(crate) async fn blobs_in(&self, hashes: &[&str], packs: Packs) -> Result<Vec<Option<[u8; 16]>>> {
        let known: Vec<_> = hashes.iter().map(|h| self.blobs.lock().unwrap().get(*h).copied()).collect();
        let missing: Vec<_> =
            hashes.iter().zip(&known).filter(|(_, k)| k.is_none()).map(|(h, _)| *h).collect();
        if missing.is_empty() {
            return Ok(known);
        }
        let filter = matches!(packs, Packs::Client).then(|| "owner_ref IS NULL".into());
        let q = Query { filter, order: Some("id DESC".into()), ..Query::default() };
        let packs = self.catalog.rows::<fg_model::fleet::Pack>(q).await?;
        let runs: Vec<_> = packs
            .iter()
            .map(|p| blobs::run(&PackFile { id: p.id, size: p.size, tail: p.tail_start..p.tail_end }))
            .collect();
        if runs.is_empty() {
            return Ok(known);
        }
        let keys = missing.iter().map(|h| blobs::key(h)).collect::<Result<Vec<_>>>()?;
        let mut found = blobs::locate(&self.store, &runs, &keys).await?.into_iter().zip(missing);
        let fill = |k: Option<[u8; 16]>| {
            k.or_else(|| {
                let (span, hash) = found.next()?;
                span.map(blob_at).inspect(|at| self.remember_blob(hash, *at))
            })
        };
        Ok(known.into_iter().map(fill).collect())
    }

    pub(crate) async fn blob_info(&self, hash: &str) -> Result<BlobInfo> {
        let at = self.blobs_in(&[hash], Packs::Any).await?.pop().flatten();
        let at = at.ok_or_else(|| Error::NotFound(format!("blob {hash}")))?;
        Ok(BlobInfo { hash: hash.into(), at, len: fg_model::formats::blob_span(&at).len })
    }
}

fn collect_unlocated<'a>(c: &'a ArrayRef, out: &mut Vec<&'a str>) {
    if let Some(s) = c.as_struct_opt() {
        if let Some(at_idx) = fg_model::formats::blob_at_idx(s.fields()) {
            let (hashes, ats) = (s.column(0).as_string::<i32>(), s.column(at_idx).as_fixed_size_binary());
            out.extend(
                (0..s.len()).filter(|i| ats.is_null(*i) && hashes.is_valid(*i)).map(|i| hashes.value(i)),
            );
        } else {
            s.columns().iter().for_each(|child| collect_unlocated(child, out));
        }
    } else if let Some(l) = c.as_list_opt::<i32>() {
        collect_unlocated(l.values(), out);
    } else if let Some(l) = c.as_list_opt::<i64>() {
        collect_unlocated(l.values(), out);
    }
}

fn fill_located(c: &ArrayRef, found: &mut impl Iterator<Item = Option<[u8; 16]>>) -> Result<ArrayRef> {
    use arrow_array::{LargeListArray, ListArray, StructArray};
    if let Some(s) = c.as_struct_opt() {
        let cols: Vec<ArrayRef> = if let Some(at_idx) = fg_model::formats::blob_at_idx(s.fields()) {
            let (hashes, ats) = (s.column(0).as_string::<i32>(), s.column(at_idx).as_fixed_size_binary());
            let mut at = arrow_array::builder::FixedSizeBinaryBuilder::with_capacity(s.len(), 16);
            for i in 0..s.len() {
                match (ats.is_valid(i), hashes.is_valid(i)) {
                    (true, _) => at.append_value(ats.value(i))?,
                    (false, true) => {
                        if let Some(a) = found.next().flatten() {
                            at.append_value(a)?
                        } else {
                            at.append_null()
                        }
                    }
                    (false, false) => at.append_null(),
                }
            }
            let mut cols = s.columns().to_vec();
            cols[at_idx] = Arc::new(at.finish());
            cols
        } else {
            s.columns().iter().map(|ch| fill_located(ch, found)).collect::<Result<_>>()?
        };
        return Ok(Arc::new(StructArray::try_new(s.fields().clone(), cols, s.nulls().cloned())?));
    }
    if let Some(l) = c.as_list_opt::<i32>() {
        let arrow_schema::DataType::List(f) = l.data_type() else { unreachable!() };
        let v = fill_located(l.values(), found)?;
        return Ok(Arc::new(ListArray::try_new(f.clone(), l.offsets().clone(), v, l.nulls().cloned())?));
    }
    if let Some(l) = c.as_list_opt::<i64>() {
        let arrow_schema::DataType::LargeList(f) = l.data_type() else { unreachable!() };
        let v = fill_located(l.values(), found)?;
        return Ok(Arc::new(LargeListArray::try_new(f.clone(), l.offsets().clone(), v, l.nulls().cloned())?));
    }
    Ok(c.clone())
}

impl Shared {
    pub(crate) async fn open_actor(
        self: &Arc<Self>,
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
        let mut graph = if ir.is_empty() {
            let mut found = None;
            for raw in self.catalog.recent_job_irs().await? {
                if let Ok(g) = GraphSpec::decode(raw.as_bytes())
                    && g.nodes.contains_key(&Name::Actor(name.to_owned()))
                {
                    found = Some(g);
                    break;
                }
            }
            found.ok_or_else(|| Error::NotFound(format!("actor {name}: no submitted job defines it")))?
        } else {
            GraphSpec::decode(ir)?
        };
        if !graph.nodes.contains_key(&Name::Actor(name.to_owned())) {
            return Err(Error::Invalid(format!("actor {name}: the IR holds no actor of that name")).into());
        }
        graph.targets = [Target::Table(name.to_owned())].into();
        let meta = JobMeta { bundle, targets: vec![name.to_owned()], ..JobMeta::default() };
        let submit = Submit { ir: graph.encode(), options: Default::default(), workers, meta };
        let (job, t) = (self.submit(None, &submit).await?, self.table(name).await?);
        loop {
            if let Some(route) = self.actor_route(t) {
                return Ok(route);
            }
            if let Ok(status) = tokio::time::timeout(Duration::from_millis(10), self.jobs.wait(job)).await {
                let why = status.and_then(|s| s.reason).unwrap_or_else(|| "its job ended".into());
                return Err(Error::Failed(format!("actor {name} did not start: {why}")).into());
            }
        }
    }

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

    fn actor_route(&self, t: TableId) -> Option<Vec<ActorRoute>> {
        let fleet = self.fleet.lock().unwrap();
        let session = |h: &&crate::leases::Held| h.lease.table == t && h.lease.region.session.is_some();
        let mut held: Vec<_> = fleet.leases.values().filter(session).collect();
        held.sort_by_key(|h| h.lease.region.rank);
        let world = held.first()?.lease.region.rank.map_or(1, |r| r.1) as usize;
        let route = |h: &&crate::leases::Held| {
            let (node, addr) = fleet.addr(h.node);
            Some(ActorRoute {
                node,
                addr,
                generation: h.lease.generation,
                ticket: h.lease.region.session.clone()?,
            })
        };
        (held.len() == world).then(|| held.iter().map(route).collect()).flatten()
    }
}

pub(crate) use crate::validate::serve_blobs;

pub(crate) fn ticket(names: &[Name]) -> Option<String> {
    names.iter().any(|n| matches!(n, Name::Actor(_))).then(|| fg_store::auth::random_hex(16))
}
#[cfg(test)]
#[path = "tests/chains.rs"]
mod tests;
