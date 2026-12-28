//! Hosted edits. The owner resolves key hashes against the pinned source,
//! issuing only the affected blocks to the node that parsed the input.
use crate::{
    assignment::block::received::ReceivedBlock,
    edits::{Block, Map, StagedEdit, Table, TargetPort, stage::Progress},
    jobs::jobs,
};
use std::collections::VecDeque;
use tl_core::{Error, Hash, Result, invalid};
use tl_graph::Schema;
use tl_owner::{Edit, Head, Owner, Reservation};
use tl_pack::{ReadGrant, WriteGrant};
use tl_storage::ObjectStore;
use tl_stream::{EditBlock, EditChanges, EditInput};

mod attachment;
pub use attachment::Receipt;
use attachment::{checked, single};
mod changes;
pub struct EditGrant<S> {
    staged: Option<Box<Progress>>,
    files: Vec<attachment::Pending>,
    store: Owner<S>,
    head: Head,
    target: TargetPort,
    schema: Schema,
    action: Edit<()>,
}
impl<S> EditGrant<S> {
    pub fn new(store: Owner<S>, head: Head, target: TargetPort, schema: Schema, action: Edit<()>) -> Self {
        Self { store, head, target, schema, action, staged: None, files: Vec::new() }
    }
}
struct Part {
    index: u64,
    block: Block,
    indices: Vec<u64>,
    removed: Vec<Hash>,
}
pub struct EditWriter<S> {
    prior: Option<tl_catalog::TableRoot>,
    affected: tl_table::Affected,
    grant: EditGrant<S>,
    table: Table,
    batches: u64,
    planned: bool,
    updates: Map<u64, Map<u64, u64>>,
    parts: VecDeque<Part>,
    pending: Option<(Reservation, ReceivedBlock)>,
}

impl<S: ObjectStore> EditGrant<S> {
    pub async fn receive<F: Future<Output = Result<Vec<Receipt>>> + Send>(
        mut self,
        len: u64,
        upload: impl FnOnce(Vec<WriteGrant>) -> F + Send,
    ) -> Result<(EditInput, EditWriter<S>)> {
        if !(1..=8 << 20).contains(&len) || self.schema.len() > 256 {
            return Err(invalid("hosted edit exceeds the staging budget"));
        }
        let store = &self.store;
        let Progress { prior, table, affected, batches, .. } = match self.staged.take() {
            Some(progress) => *progress,
            None => {
                let (prior, table) = jobs(store).edit_table(&self.head, &self.target, Some(&self.schema))?;
                // Limit the advisory key sets per response. Excess groupings
                // force the ordinary full reduction instead of a partial delta.
                let mut groups = store.read(|tx, _| {
                    crate::edits::Groups::load(
                        tx,
                        &self.target.node,
                        matches!(self.action, Edit::Upsert(_) | Edit::ById { delete: false, .. }),
                    )
                })?;
                if groups.groupings().count() > 64 {
                    groups = crate::edits::Groups::default();
                }
                Progress {
                    prior,
                    table,
                    affected: tl_table::Affected { groups, ..Default::default() },
                    batches: 0,
                    rows: 0,
                }
            }
        };
        store.read(|tx, f| tl_owner::check_head(tx, f, &self.head))?;
        if matches!(self.action, Edit::Replace { .. }) {
            return Err(invalid("expected hosted append, upsert or delete"));
        }
        let pending = store.reserve_payload("edits")?;
        let (etag, sum) =
            single(upload(vec![WriteGrant::issue(store.payloads().objects(), pending.key(), len)?]).await?)?;
        let meta = store.payloads().objects().head(pending.key()).await?;
        if meta.size != len || etag != meta.etag || !checked(&sum) {
            return Err(Error::PlanStale);
        }
        let read = ReadGrant::uploaded(store.payloads().objects(), pending.key(), &etag, 0..len, sum)?;
        // A raw SDK upload must never acquire a live artifact location.
        store.write(|tx, f| pending.retire(tx, f, meta))?;
        let input = EditInput {
            groupings: affected.groups.groupings().cloned().collect(),
            patch_fields: affected.groups.patch_fields(),
            files: self.files.iter().map(|f| f.reads(store.payloads().objects())).collect::<Result<_>>()?,
            schema: self.schema.clone(),
            by_id: self.action.by_id(),
            delete: self.action.deleting(),
            read,
        };
        Ok((
            input,
            EditWriter {
                prior,
                affected,
                batches,
                grant: self,
                table,
                planned: false,
                updates: Map::new(),
                parts: VecDeque::new(),
                pending: None,
            },
        ))
    }
}

impl<S: ObjectStore> EditWriter<S> {
    pub fn plan(
        &mut self,
        rows: u64,
        keys: Vec<Hash>,
        files: Vec<Hash>,
        stored: Vec<(Hash, u64)>,
        scope: &mut crate::assignment::blobs::BlobScope<'_, S>,
    ) -> Result<()> {
        let t = &self.table;
        let by_id = self.grant.action.by_id();
        let keyed = by_id || t.schema.iter().any(|f| f.key);
        if self.planned
            || !(1..=100_000).contains(&rows)
            || (keyed && rows > 8192)
            || keys.len() != if keyed { rows as usize } else { 0 }
            || !by_id && keys.iter().any(|k| blake3::Hash::from_hex(k).is_err())
        {
            return Err(invalid("expected distinct keys and 1..8192 keyed or 1..100000 unkeyed rows"));
        }
        let delete = self.grant.action.deleting();
        let store = &self.grant.store;
        tl_table::tables(store).remember(&mut self.affected, &keys)?;
        let (changes, new) = if !keyed {
            (Map::new(), (0..rows).collect())
        } else {
            tl_table::tables(store).edit_keys(t, &keys, delete, by_id)?
        };
        if !changes.is_empty() && matches!(self.grant.action, Edit::Append(_)) {
            return Err(invalid("duplicate edit key"));
        }
        self.grant.reuse_files(stored, scope)?;
        self.grant.install_files(rows, files, scope)?;
        self.updates = changes;
        self.affected.prior = keys;
        self.planned = true;
        let mut start = t.next_id;
        if !new.is_empty() {
            let (namespace, rows) = (&t.namespace, new.len() as u64);
            start = self.grant.store.write(|tx, _| tl_table::allocate_ids(tx, namespace, start, rows))?;
        }
        for (off, chunk) in new.chunks(tl_table::BLOCK_ROWS).enumerate() {
            let block = Block { start, ..Default::default() };
            self.parts.push_back(Part {
                index: t.root.blocks + off as u64,
                block,
                indices: chunk.to_vec(),
                removed: Vec::new(),
            });
            start = start.checked_add(chunk.len() as u64).ok_or(Error::PlanStale)?;
        }
        Ok(())
    }
    // Expand sparse rewrites one block at a time. A small input can
    // touch thousands of widely separated source blocks.
    fn expand(&mut self) -> Result<()> {
        let keys = &self.affected.prior;
        let delete = self.grant.action.deleting();
        if let Some((index, updates)) = self.updates.pop_first() {
            let block = self.grant.store.read(|tx, _| self.table.block(tx, index))?;
            if !block.slices.is_empty()
                || block.rows > tl_table::BLOCK_ROWS as u64
                || updates.keys().any(|p| *p >= block.rows)
            {
                return Err(Error::PlanStale);
            }
            let mut indices: Vec<_> = (0..block.rows).collect();
            let mut removed = Vec::new();
            if delete {
                indices.retain(|p| !updates.contains_key(p));
                if !self.grant.action.by_id() {
                    removed.extend(updates.values().map(|&j| keys[j as usize].clone()));
                }
            } else {
                for (pos, row) in updates {
                    indices[pos as usize] = block.rows + row;
                }
            }
            self.parts.push_front(Part { index, block, indices, removed });
        }
        Ok(())
    }
    pub fn blobs(&self) -> crate::assignment::blobs::BlobScope<'static, S>
    where
        S: Clone + 'static,
    {
        crate::assignment::blobs::BlobScope::edit(self.grant.store.clone(), self.grant.head.clone())
    }

    pub fn next_block(
        &mut self,
        blobs: &mut crate::assignment::blobs::BlobScope<'_, S>,
    ) -> Result<Option<EditBlock>> {
        self.expand()?;
        while self.parts.front().is_some_and(|p| p.indices.is_empty())
            && !(self.grant.action.by_id() && self.table.schema.iter().any(|f| f.key))
            && self.table.inline_rows.is_empty()
            && self.affected.groups.columns().next().is_none()
        {
            self.install(None)?;
            self.expand()?;
        }
        let Some(part) = self.parts.front() else { return Ok(None) };
        let store = &self.grant.store;
        let columns = block_reads(store, &part.block)?;
        let approved = part
            .block
            .columns
            .iter()
            .zip(&self.table.schema)
            .filter(|(_, field)| field.ty.holds_descriptors())
            .map(|(id, _)| id.0.clone())
            .collect();
        blobs.approve_edit(approved)?;
        Ok(Some(EditBlock { columns, indices: part.indices.clone(), original: Vec::new() }))
    }

    pub fn reserve(
        &mut self,
        changes: EditChanges,
        info: Option<ReceivedBlock>,
    ) -> Result<Option<WriteGrant>> {
        let part = self.parts.front_mut().ok_or(Error::PlanStale)?;
        if self.grant.action.by_id() && self.grant.action.deleting() {
            changes::retire(&changes, &self.grant.store, &self.table, part)?;
        }
        let old_inline = changes::record(changes, part, &self.table.schema, &mut self.affected)?;
        if self.pending.is_some() {
            return Err(Error::PlanStale);
        }
        self.table.subtract_inline(&old_inline, part.block.rows)?;
        if part.indices.is_empty() && info.is_none() {
            self.install(None)?;
            return Ok(None);
        }
        let info = info.filter(|i| i.block.rows == part.indices.len() as u64).ok_or(Error::PlanStale)?;
        let len = info.validate(&self.table.schema, false)?;
        let store = &self.grant.store;
        // A rewritten block can discard deleted keys, never introduce a
        // new key or move an existing one to a different permanent row.
        let keys = &self.affected.prior;
        if !info.block.keys.is_empty() && part.block.rows == 0 {
            if part.indices.iter().map(|&i| &keys[i as usize]).ne(info.block.keys.iter()) {
                return Err(invalid("unexpected appended key"));
            }
        } else if !info.block.keys.is_empty() {
            store.read(|tx, _| {
                info.check_keys(
                    tx,
                    &self.table,
                    part.index,
                    (!part.removed.is_empty()).then_some(&part.indices),
                )
            })?;
        }
        let pending = store.reserve_payload("tables")?;
        let grant = WriteGrant::issue(store.payloads().objects(), pending.key(), len)?;
        self.pending = Some((pending, info));
        Ok(Some(grant))
    }

    pub async fn accept(&mut self, etag: String) -> Result<()> {
        let (pending, info) = self.pending.take().ok_or(Error::PlanStale)?;
        let meta = self.grant.store.payloads().objects().head(pending.key()).await?;
        if meta.etag != etag {
            return Err(Error::PlanStale);
        }
        self.install(Some((pending, info, meta)))
    }

    fn install(&mut self, pack: Option<(Reservation, ReceivedBlock, tl_storage::ObjectMeta)>) -> Result<()> {
        let Part { index, mut block, indices, removed } = self.parts.pop_front().ok_or(Error::PlanStale)?;
        let t = &mut self.table;
        let rows = indices.len() as u64;
        self.grant.store.write(|tx, f| {
            tl_owner::check_head(tx, f, &self.grant.head)?;
            let mut keys = removed.into_iter().map(|k| (k, String::new())).collect::<Map<_, _>>();
            if let Some((pending, info, meta)) = pack {
                let entries =
                    info.block.columns.iter().map(|(id, n, sum)| (id, *n, (*sum).into())).collect::<Vec<_>>();
                pending.attach(tx, f, meta, &entries, false)?;
                info.attach_links(tx)?;
                for i in info.block.inline {
                    *t.inline_rows.entry(i).or_default() += rows;
                }
                block.bounds = info.block.bounds;
                block.columns = info.block.columns.into_iter().map(|(id, ..)| id).collect();
                tl_columns::index_block_keys(&mut keys, index, info.block.keys)?;
            } else {
                block.columns = vec![tl_run::ArtifactId::default(); t.schema.len()];
                block.bounds.clear();
            }
            if block.rows == 0 {
                t.keys.insert_unique(tx, keys)?;
                t.root.blocks += 1;
                t.next_id = t.next_id.max(block.start.checked_add(rows).ok_or(Error::PlanStale)?);
            } else if rows != block.rows {
                let previous = block.row_ids(tx)?;
                let live = indices.iter().map(|p| previous[*p as usize]).collect::<Vec<_>>();
                block.set_ids(tx, &live)?;
                t.keys.update(tx, keys)?;
            }
            t.root.rows = t
                .root
                .rows
                .checked_sub(block.rows)
                .and_then(|n| n.checked_add(rows))
                .ok_or(Error::PlanStale)?;
            if t.inline_rows.values().any(|&count| count > t.root.rows) {
                return Err(Error::PlanStale);
            }
            block.rows = rows;
            t.set_block(tx, index, &block)
        })
    }

    /// Return the uncommitted table only after every signed pack from
    /// this page was verified. The terminal count fences publication.
    pub fn advance(self) -> Result<EditGrant<S>> {
        if !self.planned || self.pending.is_some() || !self.parts.is_empty() || !self.updates.is_empty() {
            return Err(Error::PlanStale);
        }
        let mut grant = self.grant;
        let mut affected = self.affected;
        let mut prior = self.prior;
        // Never publish a partial acceleration index. The earlier keys
        // remain available in the paged duplicate index across all frames.
        let marks = affected.columns.values().flat_map(|m| m.values()).map(Vec::len).sum::<usize>();
        if affected.rows.len() > 65536 || marks > 262144 {
            prior = None;
            affected.rows.clear();
            affected.columns.clear();
            affected.groups = Default::default();
        }
        grant.staged = Some(Box::new(Progress {
            prior,
            table: self.table,
            affected,
            batches: self.batches + 1,
            rows: 0,
        }));
        Ok(grant)
    }
}

impl<S: ObjectStore> EditGrant<S> {
    /// The nodes counted `rows`. The owner never sees them.
    pub fn finish(self, rows: u64) -> Result<StagedEdit> {
        if !self.files.is_empty() {
            return Err(invalid("missing edit row after attachment"));
        }
        let progress = Progress { rows, ..*self.staged.ok_or_else(|| invalid("empty edit"))? };
        let delete = self.action.deleting();
        jobs(&self.store).finish_edit(self.head, self.target, progress, delete)
    }
}

/// Grants for every column of one block.
pub(crate) fn block_reads<S: ObjectStore>(store: &Owner<S>, block: &Block) -> Result<Vec<ReadGrant>> {
    let columns = store.read(|tx, _| {
        block
            .columns
            .iter()
            .map(|id| {
                let p = tl_owner::payload_location(tx, id)?;
                let end = p.offset.checked_add(p.len).ok_or(Error::PlanStale)?;
                ReadGrant::issue(store.payloads().objects(), &p.key, &p.etag, p.offset..end, p.checksum)
            })
            .collect::<Result<Vec<_>>>()
    })?;
    Ok(columns)
}
