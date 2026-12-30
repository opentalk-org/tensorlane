//! Blobs that a unit reads and writes. User code only gets descriptors, and it can open those that came with
//! its input or that it wrote itself.
mod read;
mod write;

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use tl_columns::visible_blobs;
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::SlotKey;
use tl_mesh::PeerMesh;
use tl_storage::PackWriter;
use tl_tables::{BlobRefs, TableStore};
use tl_types::{BlobKey, Extent, PackId, RawHash, TableRoot, TargetKey, WorkUnit};
use tokio::sync::Mutex;
use tokio::task::JoinSet;

use super::Host;
use super::budget::{Budget, Share, has_blobs};
use crate::fusion::Upstream;
use crate::metrics::MetricCollector;
use crate::stage::{InputSource, StageSpec};

pub(crate) type Descriptor = [u8; 52];

/// Larger blobs are objects of their own, and only smaller ones are read whole.
pub(crate) const PACKED: u64 = 4 << 20;

/// Where the blobs of one input column are.
enum Source {
    Table {
        tables: TableStore,
        root: Box<TableRoot>,
        column: usize,
    },
    /// Locations that came with the unit.
    Given(Arc<Map<BlobKey, Extent>>),
    /// The previous stage of a chain.
    Upstream(Arc<Blobs>),
}

struct BlobConfig {
    pub tables: TableStore,
    pub mesh: Option<Arc<PeerMesh>>,
    pub scope: String,
    /// Without it, nothing may reach the store.
    pub durable: bool,
    pub sources: Vec<(SlotKey, Source)>,
    pub dir: PathBuf,
    pub share: Share,
    pub metrics: MetricCollector,
}

pub(crate) struct Blobs {
    config: BlobConfig,
    disk: Arc<AtomicU64>,
    state: Mutex<State>,
}

/// Chunks of one pack.
type Packed = Vec<(RawHash, Extent)>;

#[derive(Default)]
struct State {
    /// Descriptors of the input with the source of their column, by content and length.
    granted: HashMap<(RawHash, u64), (usize, Descriptor)>,
    written: HashMap<RawHash, (Descriptor, Place)>,
    refs: BlobRefs,
    pack: Option<Box<dyn PackWriter>>,
    packed: Packed,
    pack_bytes: u64,
    uploads: JoinSet<Result<(PackId, Packed)>>,
    /// Bodies of a temporary stage.
    file: Option<(Arc<File>, u64)>,
    space: Vec<DiskSpace>,
    /// The last blob that was read whole. SDKs ask for one piece after the other.
    recent: Option<(RawHash, Bytes)>,
}

#[derive(Clone)]
enum Place {
    Body(Bytes),
    Stored(Extent),
    File { file: Arc<File>, offset: u64, len: u64 },
}

/// Local disk space, given back on drop.
pub(crate) struct DiskSpace {
    used: Arc<AtomicU64>,
    bytes: u64,
}

impl Drop for DiskSpace {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

fn name(descriptor: &Descriptor) -> (RawHash, u64) {
    let hash = std::array::from_fn(|i| descriptor[i]);
    (hash, u64::from_le_bytes(std::array::from_fn(|i| descriptor[44 + i])))
}

fn descriptors(batch: &RecordBatch) -> impl Iterator<Item = (usize, Descriptor)> {
    let columns = batch.columns().iter().enumerate();
    columns.flat_map(|(index, column)| {
        visible_blobs(column).filter_map(move |value| Some((index, value.try_into().ok()?)))
    })
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(work).await.map_err(runtime)?
}

impl Blobs {
    /// The blobs of a stage, if its input or output can hold any.
    pub fn of_stage(
        host: &Host,
        unit: &WorkUnit,
        spec: &StageSpec,
        upstream: Option<&Upstream>,
        budget: &Budget,
    ) -> Result<Option<Arc<Self>>> {
        if !has_blobs(spec) {
            return Ok(None);
        }
        let (op, durable) = (&spec.operation, unit.persist.durable());
        if !durable && spec.shuffle.is_some() && op.outputs.values().flatten().any(|f| f.ty.contains_blob()) {
            return Err(invalid("a temporary stage cannot send blobs to other peers"));
        }
        let mut sources = Vec::new();
        for slot in op.value_slots() {
            let input = &op.inputs[slot];
            let Some(column) = input.column else { continue };
            let source = match spec.inputs.get(&TargetKey::from(input.target())) {
                Some(table) => match &table.source {
                    InputSource::Table { root, origins, .. } => {
                        let tables = &host.tables;
                        let tables =
                            if origins.is_empty() { tables.clone() } else { tables.with_origins(origins) };
                        Source::Table { tables, root: root.clone(), column }
                    }
                    _ => Source::Given(table.blobs.clone()),
                },
                None => match upstream.and_then(|upstream| upstream.blobs.clone()) {
                    Some(blobs) => Source::Upstream(blobs),
                    None => continue,
                },
            };
            sources.push((slot.clone(), source));
        }
        Ok(Some(Arc::new(Self::new(BlobConfig {
            tables: host.tables.clone(),
            mesh: host.mesh.clone(),
            scope: spec.scope.clone(),
            durable,
            sources,
            dir: host.scratch.clone(),
            share: budget.blobs,
            metrics: host.metrics.clone(),
        }))))
    }

    fn new(config: BlobConfig) -> Self {
        Self { config, disk: Arc::default(), state: Mutex::default() }
    }

    /// Largest blob that fits in the memory of the unit.
    pub fn largest(&self) -> u64 {
        self.config.share.ram.max(PACKED)
    }

    pub fn scratch(&self) -> &Path {
        &self.config.dir
    }

    /// Reserve space for local files of the unit.
    pub fn reserve(&self, bytes: u64) -> Result<DiskSpace> {
        let limit = self.config.share.disk;
        let grow = |used: u64| used.checked_add(bytes).filter(|used| *used <= limit);
        self.disk
            .try_update(Ordering::AcqRel, Ordering::Acquire, grow)
            .map_err(|_| invalid(format!("the blobs of this unit exceed its {limit} bytes of disk")))?;
        Ok(DiskSpace { used: self.disk.clone(), bytes })
    }

    /// Disk space that is still free.
    pub fn room(&self) -> u64 {
        self.config.share.disk.saturating_sub(self.disk.load(Ordering::Acquire))
    }

    /// Let user code open the blobs of an input page, whose columns are named like their slots.
    pub async fn grant(&self, page: &RecordBatch) -> Result<()> {
        let fields = page.schema_ref().fields();
        let source = |slot: &String| self.config.sources.iter().position(|(name, _)| name == slot);
        let sources: Vec<_> = fields.iter().map(|field| source(field.name())).collect();
        let mut state = self.state.lock().await;
        for (column, descriptor) in descriptors(page) {
            let source =
                sources[column].ok_or_else(|| invalid("an input column has blobs that its type excludes"))?;
            state.granted.entry(name(&descriptor)).or_insert((source, descriptor));
        }
        Ok(())
    }

    /// Whether user code may return every descriptor in `page`.
    pub async fn check(&self, page: &RecordBatch) -> Result<()> {
        let state = self.state.lock().await;
        for (_, descriptor) in descriptors(page) {
            let (hash, len) = name(&descriptor);
            let written = state.written.get(&hash).is_some_and(|(known, _)| name(known).1 == len);
            if !written && !state.granted.contains_key(&(hash, len)) {
                return Err(runtime("the worker returned a blob that it neither got nor wrote"));
            }
        }
        Ok(())
    }

    /// Where the blob is, if user code may open it.
    async fn find(&self, descriptor: &Descriptor) -> Result<Place> {
        let (hash, len) = name(descriptor);
        let known = {
            let state = self.state.lock().await;
            let written = state.written.get(&hash).filter(|(known, _)| name(known).1 == len);
            if let Some((_, place)) = written {
                return Ok(place.clone());
            }
            state.granted.get(&(hash, len)).copied()
        };
        let (source, descriptor) =
            known.ok_or_else(|| runtime("the worker asked for a blob that is not in its input"))?;
        let place = self.locate(source, &descriptor).await?;
        place.ok_or_else(|| invalid("no input says where a blob is stored"))
    }

    async fn locate(&self, source: usize, descriptor: &Descriptor) -> Result<Option<Place>> {
        match &self.config.sources[source].1 {
            Source::Table { tables, root, column } => {
                tables.resolve_blob(root, *column, descriptor).await.map(|extent| Some(Place::Stored(extent)))
            }
            Source::Given(extents) => {
                let (blake3, len) = name(descriptor);
                // Equal content may have several places.
                let mut same = extents.range(BlobKey { blake3, gen_or_0: 0 }..);
                let found = same.next().filter(|(key, extent)| key.blake3 == blake3 && extent.len == len);
                Ok(found.map(|(_, extent)| Place::Stored(extent.clone())))
            }
            Source::Upstream(blobs) => blobs.passed_on(descriptor).await,
        }
    }

    /// A blob in the output of this stage: its own, or one of any of its inputs.
    fn passed_on<'a>(&'a self, descriptor: &'a Descriptor) -> BoxFuture<'a, Result<Option<Place>>> {
        Box::pin(async move {
            let (hash, _) = name(descriptor);
            let known = {
                let state = self.state.lock().await;
                if let Some((_, place)) = state.written.get(&hash) {
                    return Ok(Some(place.clone()));
                }
                state.granted.get(&name(descriptor)).map(|(source, _)| *source)
            };
            if let Some(source) = known {
                return self.locate(source, descriptor).await;
            }
            // An operator in this process passes descriptors on without asking for them.
            let mut failure = None;
            for source in 0..self.config.sources.len() {
                match self.locate(source, descriptor).await {
                    Ok(Some(place)) => return Ok(Some(place)),
                    Ok(None) => {}
                    Err(error) => failure = Some(error),
                }
            }
            failure.map_or(Ok(None), Err)
        })
    }
}
