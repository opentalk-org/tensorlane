//! An owner issues capabilities for the current lease only. Publication
//! attaches the verified dependency list in the table transaction.
mod dense;
pub(super) mod local;
use crate::assignment::*;
use tl_core::{Hash, Set};
use tl_owner::Reservation;
use tl_pack::{BlobPacket, BlobReply, PART_BYTES, ReadGrant, WriteGrant};
use tl_run::ArtifactId;

type Pack = Vec<(String, u64)>;

struct Large {
    reservation: Reservation,
    upload: tl_storage::R2Upload,
    len: u64,
    issued: usize,
    tags: Vec<String>,
}

impl Large {
    fn record(&mut self, tags: Vec<String>) -> Result<()> {
        if self.issued != self.tags.len() + tags.len() || tags.iter().any(|t| t.len() > 256) {
            return Err(invalid("unexpected multipart receipts"));
        }
        self.tags.extend(tags);
        Ok(())
    }
}

pub(crate) enum Source<'a, S> {
    Job(&'a JobAccess<S>),
    Edit(Box<(Owner<S>, Head)>),
}

impl<S> Source<'_, S> {
    fn store(&self) -> &Owner<S> {
        match self {
            Self::Job(job) => &job.store,
            Self::Edit(state) => &state.0,
        }
    }

    fn check(&self, tx: &dyn tl_db::Transaction, f: &tl_owner::Fence) -> Result<()> {
        match self {
            Self::Job(job) => job.write.active(tx, f).map(drop),
            Self::Edit(state) => tl_owner::check_head(tx, f, &state.1),
        }
    }
}

pub struct BlobScope<'a, S> {
    owner: Source<'a, S>,
    approved: std::borrow::Cow<'a, Set<String>>,
    uploaded: Set<String>,
    pending: Option<(Reservation, Pack)>,
    large: Option<Large>,
    /// The next block of each paged input root, issued strictly in order.
    pages: Map<Hash, u64>,
}

impl<S: ObjectStore> JobAccess<S> {
    pub fn blob_scope<'a>(&'a self, inputs: &'a IssuedInputs) -> BlobScope<'a, S> {
        BlobScope {
            owner: Source::Job(self),
            approved: std::borrow::Cow::Borrowed(&inputs.approved),
            uploaded: Set::new(),
            pending: None,
            large: None,
            pages: inputs.inputs.grants.page_starts(),
        }
    }
}

impl<S: ObjectStore> BlobScope<'_, S> {
    pub(crate) fn edit(store: Owner<S>, head: Head) -> Self {
        Self {
            owner: Source::Edit(Box::new((store, head))),
            approved: Default::default(),
            uploaded: Set::new(),
            pending: None,
            large: None,
            pages: Map::new(),
        }
    }

    /// A worker's input page. Pages are first issued in order; a later scan
    /// of the same root (a second slot or pass) may request any page up to
    /// the frontier again. Pages extend the descriptors this assignment may
    /// share.
    pub fn input_page(&mut self, root: &Hash, start: u64) -> Result<tl_pack::QueryGrants> {
        let Source::Job(job) = &self.owner else { return Err(Error::PlanStale) };
        if self.pages.get(root).is_none_or(|&frontier| start > frontier) {
            return Err(invalid("input page out of order"));
        }
        let mut page = job.input_page(root, start)?;
        // The last page leaves no successor: every start is then issued.
        let next = page.reads.page_starts().remove(root).unwrap_or(u64::MAX);
        let frontier = self.pages.get_mut(root).ok_or(Error::PlanStale)?;
        *frontier = (*frontier).max(next);
        self.approved.to_mut().append(&mut page.approved);
        Ok(page.reads)
    }

    pub fn has_uploaded(&self) -> bool {
        !self.uploaded.is_empty() || self.pending.is_some() || self.large.is_some()
    }

    pub(crate) fn record_edit(&mut self, hash: String) -> Result<()> {
        if !matches!(self.owner, Source::Edit(_)) {
            return Err(Error::PlanStale);
        }
        self.uploaded.insert(hash);
        Ok(())
    }

    pub(crate) fn approve_edit(&mut self, columns: Set<String>) -> Result<()> {
        if !matches!(self.owner, Source::Edit(_)) {
            return Err(Error::PlanStale);
        }
        self.approved = std::borrow::Cow::Owned(columns);
        Ok(())
    }

    fn active(&self) -> Result<()> {
        if let Source::Job(job) = &self.owner {
            current(&job.state)?;
        }
        self.owner.store().read(|tx, f| self.owner.check(tx, f))
    }

    fn allowed(&self, tx: &dyn tl_db::Transaction, id: &str) -> Result<()> {
        if let Source::Job(job) = self.owner
            && let Some(peer) = &job.peer
        {
            for (column, pages) in peer.remote.values() {
                if let Some(column) = column
                    && pages
                        .lock()
                        .map_err(|_| Error::PlanStale)?
                        .shared
                        .get(column)
                        .is_some_and(|ids| ids.contains(id))
                {
                    return Ok(());
                }
            }
        }
        tl_owner::authorize_blob(tx, &self.approved, &self.uploaded, id)
    }

    pub async fn request(&mut self, packet: BlobPacket) -> Result<BlobReply> {
        self.active()?;
        let store = self.owner.store();
        // Edits can preserve a descriptor from the assigned block but
        // never need to open that file or initiate multipart uploads.
        if matches!(self.owner, Source::Edit(_)) {
            return Err(Error::PlanStale);
        }
        match packet {
            BlobPacket::Share(port, entries) => {
                let Source::Job(job) = self.owner else { return Err(Error::PlanStale) };
                if job.feed.is_empty() || entries.len() > 4096 {
                    return Err(Error::PlanStale);
                }
                store.read(|tx, _| {
                    for (column, id) in &entries {
                        let schema = match &job.bundle {
                            Some(bundle) => bundle.projection(&port, None)?,
                            None if port.is_empty() => &job.write.schema,
                            _ => return Err(Error::PlanStale),
                        };
                        if !schema.get(*column).is_some_and(|f| f.ty.holds_descriptors()) {
                            return Err(Error::PlanStale);
                        }
                        self.allowed(tx, id)?;
                    }
                    Ok(())
                })?;
                let mut pages = job
                    .outbox
                    .ports
                    .get(&port)
                    .ok_or(Error::PlanStale)?
                    .lock()
                    .map_err(|_| Error::PlanStale)?;
                if pages.shared.values().map(Set::len).sum::<usize>() + entries.len() > 65_536 {
                    return Err(invalid("too many stream blob grants"));
                }
                for (column, id) in entries {
                    pages.shared.entry(column).or_default().insert(id);
                }
                Ok(BlobReply::Done)
            }
            BlobPacket::Read(requests) => {
                if requests.len() > 128 {
                    return Err(invalid("too many blob ranges"));
                }
                store.read(|tx, f| {
                    let mut grants = Vec::new();
                    for (id, r) in requests {
                        self.allowed(tx, &id)?;
                        let id = ArtifactId(id);
                        let loc = tl_owner::payload_location(tx, &id)?;
                        tl_owner::check_blob(&loc, f.id(), &id, loc.len)?;
                        if r.end > loc.len || r.start >= r.end || r.end - r.start > PART_BYTES {
                            return Err(invalid("invalid assigned range"));
                        }
                        grants.push(ReadGrant::extent(
                            store.payloads().objects(),
                            &loc,
                            loc.offset + r.start..loc.offset + r.end,
                        )?);
                    }
                    Ok(BlobReply::Reads(grants))
                })
            }
            BlobPacket::Dense(ids) => {
                if ids.len() > 128 {
                    return Err(invalid("too many blob ranges"));
                }
                store.read(|tx, f| {
                    let mut extents = Vec::with_capacity(ids.len());
                    for (i, id) in ids.into_iter().enumerate() {
                        self.allowed(tx, &id)?;
                        let id = ArtifactId(id);
                        let loc = tl_owner::payload_location(tx, &id)?;
                        tl_owner::check_blob(&loc, f.id(), &id, loc.len)?;
                        if loc.len == 0 || loc.len > PART_BYTES {
                            return Err(invalid("invalid assigned range"));
                        }
                        extents.push((i as u32, loc));
                    }
                    let runs = dense::abutting(extents);
                    let runs = runs.into_iter().map(|(first, end, members)| {
                        Ok((
                            ReadGrant::extent(store.payloads().objects(), &first, first.offset..end)?,
                            members,
                        ))
                    });
                    Ok(BlobReply::Dense(runs.collect::<Result<_>>()?))
                })
            }
            BlobPacket::Write(_) => Err(Error::PlanStale),
            BlobPacket::Parts(len, tags) => {
                let size = tl_pack::blob_part_size(len)?;
                if self.large.is_none() {
                    if matches!(&self.owner,Source::Job(job) if job.write.is_transient())
                        || !tags.is_empty()
                        || len <= 32 << 20
                        || self.uploaded.len() >= 65536
                    {
                        return Err(invalid("invalid joined file grant"));
                    }
                    let mut reservation = store.reserve_payload("blobs/standalone")?;
                    let upload = store
                        .payloads()
                        .objects()
                        .r2()?
                        .begin(reservation.key(), tl_storage::Condition::Absent)
                        .await?;
                    reservation.track(store, &upload)?;
                    self.large = Some(Large { reservation, upload, len, issued: 0, tags: Vec::new() });
                }
                let large = self.large.as_mut().unwrap();
                large.record(tags)?;
                let end = (large.issued + 32).min(len.div_ceil(size) as usize);
                if large.len != len || end <= large.issued {
                    return Err(Error::PlanStale);
                }
                let urls = (large.issued..end)
                    .map(|i| WriteGrant::part(&large.upload, i, size, len))
                    .collect::<Result<_>>()?;
                large.issued = end;
                Ok(BlobReply::Parts(urls))
            }
            BlobPacket::Complete(hash, tags) => {
                let mut large = self.large.take().ok_or(Error::PlanStale)?;
                large.record(tags)?;
                let digest = blake3::Hash::from_hex(&hash).map_err(|_| Error::PlanStale)?;
                let id = ArtifactId(hash);
                let size = tl_pack::blob_part_size(large.len)?;
                let meta = large.upload.complete_signed(large.tags, size, large.len).await?;
                self.active()?;
                store.write(|tx, f| {
                    self.owner.check(tx, f)?;
                    large.reservation.attach(tx, f, meta, &[(&id, large.len, digest)], false)
                })?;
                self.uploaded.insert(id.0);
                Ok(BlobReply::Done)
            }
        }
    }

    pub fn reserve(&mut self, pack: Pack) -> Result<WriteGrant> {
        self.active()?;
        if self.pending.is_some()
            || matches!(&self.owner,Source::Job(job) if job.write.is_transient())
            || pack.is_empty()
            || pack.len() > 4096
            || self.uploaded.len() + pack.len() > 65536
            || pack.iter().any(|(hash, _)| blake3::Hash::from_hex(hash).is_err())
        {
            return Err(invalid("invalid joined blob upload"));
        }
        use tl_pack::{PACK_BYTES, PACKED_BYTES};
        let len = pack.iter().fold(0u64, |sum, (_, n)| sum.saturating_add(*n));
        // Packs hold values through 4 MiB, up to 32 MiB. An in-memory
        // standalone value keeps a single PUT through the 64 MiB frame bound.
        let packed = pack.len() > 1 || len <= PACKED_BYTES as u64;
        if len > 64 << 20
            || packed && (len > PACK_BYTES as u64 || pack.iter().any(|(_, n)| *n > PACKED_BYTES as u64))
        {
            return Err(invalid("oversized joined blob pack"));
        }
        let store = self.owner.store();
        let pending = store.reserve_payload(if pack.len() == 1 && len > PACKED_BYTES as u64 {
            "blobs/standalone"
        } else {
            "blobs/packs"
        })?;
        let grant = WriteGrant::issue(store.payloads().objects(), pending.key(), len)?;
        self.pending = Some((pending, pack));
        Ok(grant)
    }

    pub async fn accept(&mut self, etag: String) -> Result<()> {
        let (pending, pack) = self.pending.take().ok_or(Error::PlanStale)?;
        let store = self.owner.store();
        let meta = store.payloads().objects().head(pending.key()).await?;
        if meta.etag != etag {
            return Err(Error::PlanStale);
        }
        self.active()?;
        let ids = pack.into_iter().map(|(hash, len)| (ArtifactId(hash), len)).collect::<Vec<_>>();
        let entries = ids
            .iter()
            .map(|(id, len)| Ok((id, *len, blake3::Hash::from_hex(&id.0).map_err(|_| Error::PlanStale)?)))
            .collect::<Result<Vec<_>>>()?;
        store.write(|tx, f| {
            self.owner.check(tx, f)?;
            pending.attach(tx, f, meta, &entries, false)
        })?;
        self.uploaded.extend(ids.into_iter().map(|(id, _)| id.0));
        Ok(())
    }

    pub fn authorize(&self, info: &mut ReceivedBlock, trusted: bool) -> Result<()> {
        if info.block.links.is_empty() {
            return Ok(());
        }
        if !trusted {
            return Err(invalid("blob publication needs an authorized node"));
        }
        self.active()?;
        if matches!(&self.owner,Source::Job(job) if job.write.is_transient()) {
            // No object grant, durable link or catalog authority is created
            // from a temporary block. A consumer must independently authorize
            // each durable reference before receiving a grant or publishing.
            info.authorized = true;
            return Ok(());
        }
        let mut budget = 8192usize;
        self.owner.store().read(|tx, f| {
            for (_, entries) in &info.block.links {
                budget =
                    budget.checked_sub(entries.len()).ok_or_else(|| invalid("too many blob references"))?;
                for (id, len) in entries {
                    self.allowed(tx, &id.0)?;
                    tl_owner::check_blob(&tl_owner::payload_location(tx, id)?, f.id(), id, *len)?;
                }
            }
            Ok(())
        })?;
        info.authorized = true;
        Ok(())
    }
}
