//! An export grants the embedded node only the approved ranges. The import
//! holds the destination snapshot until a joined node confirms every column.
use crate::{
    assignment::{
        inventory::{self, Upload},
        verification::validate,
    },
    jobs::Jobs,
};
use futures::future::BoxFuture;
use tl_core::{Error, Map, Result, invalid};
use tl_graph::{InputSpec, LineageId, OpKind};
use tl_history::{Schemas, TransferTarget};
use tl_pack::{Outbound, ReadGrant, VerifyPack, linked_artifacts, primary_key_root};
use tl_run::{Origin, SourcePack};
use tl_storage::ObjectStore;
mod layout;
pub(crate) mod slice;

impl<'a, S: ObjectStore + Clone + 'static> Jobs<'a, S> {
    /// The approved tables of `origin` with grants to send them.
    pub fn export(self, origin: Origin, sign: bool) -> Result<(SourcePack, Outbound, Vec<ReadGrant>)> {
        let snapshot = tl_history::history(self.owner).read_at(&origin.branch, Some(&origin.commit), true)?;
        let base = snapshot.base();
        let git = base.manifest.git.clone();
        if base.generation != origin.generation
            || !matches!(base.manifest.status.as_str(), "edit" | "complete")
            || git.deps_overridden
            || git.git_sha != origin.git.as_str()
        {
            return Err(invalid("push requires a current, pinned snapshot"));
        }
        let (roots, delivery) = tl_history::history(self.owner).source_roots(&origin.commit)?;
        let mut tables = Map::new();
        let mut locations = Vec::new();
        let blobs = self.owner.read(|tx, f| {
            let mut linked = Vec::new();
            let mut len = 0;
            let mut keys = 0;
            for (id, ports) in roots {
                let mut outputs = Map::new();
                for (port, root) in ports {
                    let (pack, bytes) = layout::export(tx, root, &mut locations, &mut linked)?;
                    len += bytes;
                    keys += pack.keys.len();
                    if len > 64 << 20 || locations.len() > 256 || keys > 8192 {
                        return Err(invalid("source pack exceeds upload budget"));
                    }
                    outputs.insert(port, pack);
                }
                tables.insert(id, outputs);
            }
            if tables.is_empty() {
                return Err(invalid("expected a snapshot with tables"));
            }
            let ids = linked.iter().map(String::as_str).collect::<Vec<_>>();
            inventory::export(tx, f, &ids, &mut locations)
        })?;
        let targets = base.manifest.targets.iter().map(|t| (t.node.0.clone(), t.port.clone())).collect();
        let versions = base
            .manifest
            .versions
            .iter()
            .map(|(&site, (target, commit))| {
                (
                    site,
                    tl_run::HistoricalPort {
                        node: target.node.0.clone(),
                        port: target.port.clone(),
                        commit: commit.clone(),
                    },
                )
            })
            .collect();
        let pack = SourcePack {
            origin,
            delivery,
            versions,
            parent: base.manifest.parent.clone(),
            expected: None,
            git,
            tables,
            targets,
            blobs,
            keep_map: base.manifest.keep_map.clone(),
        };
        let mut reads = Vec::new();
        if sign {
            self.owner.check_grants()?;
            let mut remaining = 512;
            for p in &locations {
                if p.blob_binding.is_some() && p.len > 32 << 20 {
                    reads.push(ReadGrant::blob(self.owner.payloads().objects(), p.clone(), &mut remaining)?);
                    continue;
                }
                let end = p.offset.checked_add(p.len).ok_or(Error::PlanStale)?;
                reads.push(ReadGrant::issue(
                    self.owner.payloads().objects(),
                    &p.key,
                    &p.etag,
                    p.offset..end,
                    p.checksum.clone(),
                )?);
            }
        }
        let store = self.owner.clone();
        let send: Outbound = Box::new(move |grants| {
            Box::pin(async move {
                let _guard = snapshot;
                if grants.is_empty() || grants.len() > 768 {
                    return Err(Error::PlanStale);
                }
                let mut tags = Vec::new();
                for grant in grants {
                    let selected = grant.select(&locations)?;
                    if let Some(i) = grant.part() {
                        let p = selected[0];
                        let width = tl_pack::PART_BYTES;
                        if i >= 512 || i as u64 * width >= p.len || p.blob_binding.is_none() {
                            return Err(Error::PlanStale);
                        }
                        let start = p.offset + i as u64 * width;
                        let end = (p.offset + p.len).min(start.saturating_add(width));
                        let bytes = store.read_extent(p, start, end).await?;
                        tags.push(grant.upload(bytes).await?);
                        continue;
                    }
                    if selected.iter().map(|p| p.len).sum::<u64>() > 64 << 20 {
                        return Err(Error::PlanStale);
                    }
                    let ranges = selected.into_iter().cloned().collect::<Vec<_>>();
                    let mut bytes = Vec::with_capacity(ranges.iter().map(|p| p.len as usize).sum());
                    for range in store.ranges(&ranges).await? {
                        bytes.extend_from_slice(&range);
                    }
                    tags.push(grant.upload(bytes.into()).await?);
                }
                Ok(tags)
            })
        });
        Ok((pack, send, reads))
    }

    /// Install a received pack and publish it once every column is verified.
    pub fn commit_push(
        self,
        target: TransferTarget,
        pack: SourcePack,
        schemas: Schemas,
        upload: Upload<'a>,
        verify: Box<dyn FnOnce(VerifyPack) -> BoxFuture<'a, Result<()>> + Send + 'a>,
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if pack.tables.is_empty()
                || pack.tables.values().map(Map::len).sum::<usize>() > 64
                || pack.tables.keys().ne(schemas.keys())
            {
                return Err(invalid("invalid source pack declarations"));
            }
            if pack.delivery.keys().ne(pack.tables.keys())
                || pack.delivery.values().map(|o| o.moved.len()).sum::<usize>() > 8192
            {
                return Err(invalid("invalid delivery metadata"));
            }
            let mut len = 0;
            let mut tables = Vec::new();
            let mut count = 0;
            let mut keys = 0;
            for (id, outputs) in &pack.tables {
                let node = &schemas[id];
                let fields = &node.outputs;
                let literal = match &node.kind {
                    OpKind::Input(InputSpec::Inline(rows)) => Some(rows),
                    _ => None,
                };
                if outputs.is_empty() || fields.keys().ne(outputs.keys()) {
                    return Err(Error::PlanStale);
                }
                for (port, part) in outputs {
                    let schema = &fields[port];
                    let editable = matches!(node.kind, OpKind::Input(InputSpec::Editable));
                    if part.namespace.is_empty()
                        || (editable && part.alignment.is_some())
                        || ((editable || literal.is_some())
                            && (part.namespace != *id || part.identities.is_some()))
                        || literal
                            .is_some_and(|rows| part.next_id != rows.len() as u64 || part.positions.is_some())
                        || part
                            .identities
                            .as_ref()
                            .is_some_and(|ids| ids.len() > 8192 || ids.len() as u64 != part.next_id)
                    {
                        return Err(invalid("invalid transferred row identities"));
                    }
                    len += validate(schema, part)?;
                    if (editable || literal.is_some())
                        && (!pack.delivery[id].moved.is_empty()
                            || pack.delivery[id].scopes != part.blocks.iter().sum::<u64>())
                    {
                        return Err(Error::PlanStale);
                    }
                    tables.push((
                        schema.clone(),
                        part.blocks.clone(),
                        primary_key_root(&part.keys)?,
                        part.inline_rows.clone(),
                        literal.cloned(),
                    ));
                    count += part.columns.len();
                    keys += part.keys.len();
                }
            }
            if len > 64 << 20 || count > 256 || keys > 8192 {
                return Err(invalid("invalid source payload budget"));
            }
            if let TransferTarget::Branch { head, trusted: false } = &target {
                self.owner.read(|tx, _| tl_history::authorize_transfer(tx, &head.branch))?;
            }
            if let TransferTarget::Branch { head, .. } = &target
                && let Some(current) = &head.expected
            {
                let (roots, delivery) = tl_history::history(self.owner).source_roots(current)?;
                let prior = tl_history::history(self.owner).read_at(&head.branch, Some(current), true)?;
                let same = delivery == pack.delivery
                    && roots.keys().eq(pack.tables.keys())
                    && roots.iter().all(|(id, ports)| {
                        ports.iter().eq(pack.tables[id].iter().map(|(name, t)| (name, &t.root)))
                    });
                if same
                    && prior.base().manifest.versions == tl_history::transfer_versions(&pack)?
                    && prior.base().manifest.keep_map == pack.keep_map
                    && prior
                        .base()
                        .manifest
                        .targets
                        .iter()
                        .map(|t| (&t.node.0, &t.port))
                        .eq(pack.targets.iter().map(|(id, p)| (id, p)))
                    && prior.base().manifest.git == pack.git
                    && prior.base().generation == head.generation
                {
                    return Ok(current.clone());
                }
                if pack.git.run_id.is_empty()
                    && (prior.base().manifest.status != "edit"
                        || roots.keys().any(|id| !pack.tables.contains_key(id)))
                {
                    return Err(Error::PlanStale);
                }
            }
            let columns =
                pack.tables.values().flat_map(Map::values).flat_map(|t| &t.columns).collect::<Vec<_>>();
            self.owner.read(|tx, f| target.check(tx, f, &pack))?;
            let blobs = linked_artifacts(&pack.blobs)?;
            if columns.iter().any(|(id, ..)| blobs.iter().any(|(b, ..)| id == b)) {
                return Err(invalid("column and blob identities overlap"));
            }
            let (staged, reads) = inventory::stage(self.owner, &columns, &blobs, upload).await?;
            verify(VerifyPack { tables, reads, links: pack.blobs.clone() }).await?;
            self.owner.write(|tx, f| {
                target.check(tx, f, &pack)?;
                for batch in staged {
                    batch.attach(tx, f)?;
                }
                for (column, links) in &pack.blobs {
                    tx.attach(column, &links.keys().map(String::as_str).collect::<Vec<_>>())?;
                }
                let mut roots = Map::new();
                for (lineage, ports) in &pack.tables {
                    let mut outputs = Map::new();
                    for (port, part) in ports {
                        let node = &schemas[lineage];
                        let root = layout::restore(tx, node, port, part)?;
                        outputs.insert(port.clone(), root);
                    }
                    roots.insert(LineageId(lineage.clone()), outputs);
                }
                target.publish(tx, f, &pack, roots, &schemas)
            })
        })
    }
}
