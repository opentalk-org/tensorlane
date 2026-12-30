//! Store new blobs: in packs of the unit, as objects of their own, or on local disk for a temporary stage.
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use bytes::Bytes;
use tl_columns::{BlobHint, blob_descriptor, write_blob_hint};
use tl_core::{Result, invalid, runtime};
use tl_graph::SlotKey;
use tl_mesh::Mesh;
use tl_objects::Tally;
use tl_storage::Storage;
use tl_tables::{BlobRefs, BlobValue};
use tl_types::{BlobExtent, BlobKey, BlobLocation, Extent};

use super::{Blobs, Descriptor, PACKED, Place, Source, State, blocking, descriptors, name};

const PACK_CHUNKS: usize = 4096;
/// Packs that are uploaded at the same time.
const UPLOADS: usize = 2;

impl Blobs {
    /// Store a new blob and return its descriptor. Equal ones are stored once.
    pub async fn write(&self, data: Bytes) -> Result<Descriptor> {
        let mut state = self.state.lock().await;
        let len = data.len() as u64;
        if len > self.largest() {
            return Err(invalid(format!("a blob of {len} bytes exceeds the memory of this unit")));
        }
        if self.config.durable && len > PACKED {
            return self.upload(&mut state, data).await;
        }
        let mut descriptor = blob_descriptor(&data);
        let (hash, _) = name(&descriptor);
        if let Some((known, _)) = state.written.get(&hash) {
            return Ok(*known);
        }
        let place = if self.config.durable {
            if state.pack.is_none() {
                state.pack = Some(self.config.tables.storage().pack(&self.config.scope));
            }
            let pack = state.pack.as_mut().ok_or_else(|| runtime("no open pack"))?;
            let (extent, pack_id) = (pack.push(data.clone(), hash)?, pack.pack_id());
            let offset = u32::try_from(extent.offset).map_err(runtime)?;
            let hint = BlobHint::Packed { origin_idx: 0, scope_idx: 0, offset, pack_tag: pack_id as u16 };
            write_blob_hint(&mut descriptor, hint)?;
            let location = BlobLocation::Packed { pack_id, offset: extent.offset, len };
            let stored = BlobExtent { origin_idx: 0, scope_id: self.config.scope.clone(), location };
            state.refs.insert(BlobKey { blake3: hash, gen_or_0: 0 }, stored);
            state.packed.push((hash, extent));
            state.pack_bytes += len;
            Place::Body(data)
        } else {
            self.spill(&mut state, data).await?
        };
        state.written.insert(hash, (descriptor, place));
        // Two packs may be on their way while a third one fills.
        if state.pack_bytes >= (self.config.share.ram / 3).clamp(1, 64 << 20)
            || state.packed.len() >= PACK_CHUNKS
        {
            self.flush(&mut state).await?;
        }
        Ok(descriptor)
    }

    /// A temporary blob never leaves this host.
    async fn spill(&self, state: &mut State, data: Bytes) -> Result<Place> {
        let len = data.len() as u64;
        let space = self.reserve(len)?;
        let (file, offset) = match state.file.take() {
            Some(open) => open,
            None => {
                let dir = self.config.dir.clone();
                let file = blocking(move || tempfile::tempfile_in(dir).map_err(runtime)).await?;
                (Arc::new(file), 0)
            }
        };
        let target = file.clone();
        blocking(move || target.write_all_at(&data, offset).map_err(runtime)).await?;
        state.file = Some((file.clone(), offset + len));
        state.space.push(space);
        Ok(Place::File { file, offset, len })
    }

    async fn upload(&self, state: &mut State, data: Bytes) -> Result<Descriptor> {
        let len = data.len() as u64;
        let written = self.config.tables.write_blob_value(&self.config.scope, data);
        let value = self.config.metrics.blob(written).await?;
        let BlobValue::Stored { descriptor, key: name, extent } = value else {
            return Err(runtime("a large blob was not stored"));
        };
        let BlobLocation::Standalone { key, .. } = &extent.location else {
            return Err(runtime("a large blob has no object of its own"));
        };
        let place = Place::Stored(Extent { origin: 0, key: key.clone(), offset: 0, len, hash: name.blake3 });
        state.refs.insert(name, extent);
        state.written.insert(name.blake3, (descriptor, place));
        Ok(descriptor)
    }

    /// Start to upload the open pack.
    async fn flush(&self, state: &mut State) -> Result<()> {
        while state.uploads.len() >= UPLOADS {
            self.uploaded(state).await?;
        }
        let Some(pack) = state.pack.take() else { return Ok(()) };
        let (id, packed) = (pack.pack_id(), std::mem::take(&mut state.packed));
        state.pack_bytes = 0;
        let metrics = self.config.metrics.clone();
        state
            .uploads
            .spawn(Tally::carry(async move { metrics.blob(pack.finish()).await.map(|_| (id, packed)) }));
        Ok(())
    }

    /// Let go of the bodies of a pack that is in the store.
    async fn uploaded(&self, state: &mut State) -> Result<()> {
        let Some(done) = state.uploads.join_next().await else { return Ok(()) };
        let (id, packed) = done.map_err(runtime)??;
        for (hash, extent) in packed {
            if let Some((_, place)) = state.written.get_mut(&hash) {
                *place = Place::Stored(extent);
            }
        }
        match &self.config.mesh {
            Some(mesh) => mesh.advertise_pack_in(&self.config.scope, id).await,
            None => Ok(()),
        }
    }

    /// Store the blobs of an output page that so far only exist in the scratch space of an earlier stage.
    pub async fn settle(&self, page: &RecordBatch) -> Result<()> {
        let temporary = |(_, source): &(SlotKey, Source)| matches!(source, Source::Upstream(blobs) if !blobs.config.durable);
        if !self.config.durable || !self.config.sources.iter().any(temporary) {
            return Ok(());
        }
        for (_, descriptor) in descriptors(page).collect::<Vec<_>>() {
            if self.state.lock().await.written.contains_key(&name(&descriptor).0) {
                continue;
            }
            let place = self.passed_on(&descriptor).await?;
            if let Some(place @ (Place::File { .. } | Place::Body(_))) = place {
                let data = self.load(&place).await?;
                self.write(data).await?;
            }
        }
        Ok(())
    }

    /// Wait until every new blob is durable. Returns where they are.
    pub async fn finish(&self) -> Result<BlobRefs> {
        let mut state = self.state.lock().await;
        self.flush(&mut state).await?;
        while !state.uploads.is_empty() {
            self.uploaded(&mut state).await?;
        }
        Ok(std::mem::take(&mut state.refs))
    }
}
