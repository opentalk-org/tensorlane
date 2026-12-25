//! The payload state of one store handle: object I/O and the in-process
//! state shared by readers and writers. None of it needs the catalog.
use std::{
    path::Path,
    sync::{Arc, Mutex, atomic::AtomicBool},
};
use tl_core::{Hash, Map};
use tl_pack::{Flights, Recent, Residency};
use tl_run::ArtifactId;
use tokio::sync::Notify;

/// Held by value in `Owner`. A clone shares every map and cache, but a job
/// or query can change its own `residency.mode` and scope its `flights`.
#[derive(Clone)]
pub struct Payloads<S> {
    pub(crate) objects: S,
    /// The provider and region of `objects`, fixed when the store opens.
    pub(crate) zone: String,
    pub(crate) residency: Residency,
    /// Open output writers. Their identity also identifies the owner.
    pub(crate) writers: Writers,
    pub(crate) uploads: Uploads,
    /// Payload extents being read, shared by concurrent readers.
    pub flights: Flights,
    /// Objects this process wrote recently, read back without a download.
    pub(crate) recent: Recent,
}

impl<S> Payloads<S> {
    pub fn objects(&self) -> &S {
        &self.objects
    }
    pub fn residency(&self) -> &Residency {
        &self.residency
    }
    pub fn writers(&self) -> &Writers {
        &self.writers
    }
    pub fn uploads(&self) -> &Uploads {
        &self.uploads
    }
    pub fn recent(&self) -> &Recent {
        &self.recent
    }

    /// `directory` holds the disposable residency database. `zone` is the
    /// `objects.zone()` the catalog was checked against.
    pub(crate) fn new(directory: &Path, objects: S, zone: String) -> Self {
        Self {
            objects,
            zone,
            residency: Residency::new(directory),
            writers: Default::default(),
            uploads: Default::default(),
            flights: Default::default(),
            recent: Default::default(),
        }
    }
}

// This owner has exclusive use of the catalog. Invalidate open readers
// when the durable generation changes, without querying SQLite per frame.
// The index has one entry per live writer and is empty on owner restart.
pub type Writers = Arc<Mutex<tl_core::Map<Hash, Arc<AtomicBool>>>>;

pub type Uploads = Arc<Mutex<Map<ArtifactId, Arc<Notify>>>>;
