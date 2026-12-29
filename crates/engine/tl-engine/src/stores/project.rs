//! The store of one project: where it is, and its objects and refs.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Error, Result, invalid, runtime};
use tl_mesh::PeerMesh;
use tl_objects::{InputFiles, LocalObjects, LocalObjectsConfig, Objects, S3Objects};
use tl_refs::{ObjectRefs, PostgresRefs, PostgresRefsConfig, RefKeys, Refs, RefsBackend};
use tl_run::{GcPolicy, StoreId};
use tl_storage::{PeerFetcher, SlabConfig, StorageConfig};

use super::bucket::Bucket;
use super::header::{HEADER, Header};
use super::removal::REMOVED;
use super::{EngineStores, StoresConfig};
use crate::migrate::home;
use crate::seams::{MigratableRefs, RefsOpener};

const CONNECTIONS: u32 = 16;
/// Most disk for the cache of one store, and how it is divided.
const SLAB: u64 = 32 << 30;
const SEGMENT: usize = 4 << 20;
const RING: usize = 4;

pub(super) const ORIGINS: &str = "origins";

/// Where the objects of a store are.
#[derive(Clone, Debug)]
pub enum Place {
    Disk(PathBuf),
    /// A prefix of a bucket. The directory only remembers which one, so that a change of settings cannot
    /// silently start an empty store.
    Bucket {
        bucket: Bucket,
        pointer: PathBuf,
    },
}

/// What this machine has for stores, wherever they are.
#[derive(Clone)]
pub struct StoreHost {
    /// Directory for caches and locks, outside of every store so that a copy of one has none.
    pub cache: PathBuf,
    /// Address of the database, for refs that need more than one commit per second on a branch.
    pub postgres: Option<String>,
}

/// How the engine uses a store.
pub struct StoreUse {
    /// Bytes of this disk that are free. The cache takes at most a tenth.
    pub free: u64,
    pub mesh: Option<Arc<PeerMesh>>,
    /// Files outside the store that pipelines may read.
    pub inputs: InputFiles,
    /// Directory for rows that no commit lists.
    pub scratch: PathBuf,
}

/// An open store without an engine.
#[derive(Clone)]
pub struct ProjectStore {
    pub id: StoreId,
    pub place: Place,
    pub backend: RefsBackend,
    host: StoreHost,
    objects: Arc<dyn Objects>,
    refs: Arc<dyn Refs>,
}

impl Place {
    /// The part of `bucket` for `project`, or `dir` without one.
    pub fn of(dir: &Path, bucket: Option<Bucket>, project: &str) -> Result<Self> {
        Ok(match bucket {
            None => Self::Disk(dir.to_owned()),
            Some(bucket) => Self::Bucket { bucket: bucket.at(project)?, pointer: dir.to_owned() },
        })
    }

    pub(super) fn dir(&self) -> &Path {
        match self {
            Self::Disk(dir) | Self::Bucket { pointer: dir, .. } => dir,
        }
    }

    /// Repositories with the sources of versions that this store fetched, one for each other store.
    pub fn origins(&self) -> PathBuf {
        self.dir().join(ORIGINS)
    }

    /// The URL of the bucket, if it is one.
    pub fn bucket(&self) -> Option<String> {
        match self {
            Self::Disk(_) => None,
            Self::Bucket { bucket, .. } => Some(bucket.location()),
        }
    }

    /// The store that the directory names, or `None` before the first use. Fails if it belongs to another place.
    pub fn known(&self) -> Result<Option<StoreId>> {
        Ok(self.header()?.map(|header| StoreId(header.store_id)))
    }

    /// What the directory says about its store, or `None` before the first use.
    fn header(&self) -> Result<Option<Header>> {
        let Some(header) = Header::read(&self.dir().join(HEADER))? else { return Ok(None) };
        if header.bucket.as_deref().map(|bucket| bucket.trim_end_matches('/')) != self.bucket().as_deref() {
            let kept = header.bucket.as_deref().unwrap_or("its own directory");
            let asked = self.bucket().unwrap_or_else(|| "none".into());
            return Err(invalid(format!(
                "this store keeps its data in {kept}, but the settings name the bucket {asked}; changing them \
                 does not move data, so choose a fresh store"
            )));
        }
        Ok(Some(header))
    }

    fn objects(&self, host: &StoreHost, id: &StoreId) -> Result<Arc<dyn Objects>> {
        Ok(match self {
            Self::Disk(root) => Arc::new(directory(root, host, id)?),
            Self::Bucket { bucket, .. } => Arc::new(bucket.open()?),
        })
    }

    async fn create(&self) -> Result<Header> {
        fs::create_dir_all(self.dir())
            .map_err(|error| runtime(format!("{error}: {}", self.dir().display())))?;
        let mut header = Header::fresh();
        if let Self::Bucket { bucket, .. } = self {
            header = header_of(&bucket.open()?, header).await?;
            header.bucket = self.bucket();
        }
        header.create(&self.dir().join(HEADER))
    }
}

pub(super) fn directory(root: &Path, host: &StoreHost, id: &StoreId) -> Result<LocalObjects> {
    LocalObjects::open(LocalObjectsConfig { root: root.to_owned(), lock_dir: host.locks(id) })
}

/// The header of a bucket, which a store on another machine may have written before.
async fn header_of(objects: &S3Objects, fresh: Header) -> Result<Header> {
    let body = Bytes::from(fresh.text()?);
    if objects.put_if_absent(HEADER, body).await?.is_some() {
        return Ok(fresh);
    }
    let found = objects.get(HEADER).await?.ok_or_else(|| runtime("the bucket lost its store.toml"))?;
    Header::parse(&found.0)
}

impl StoreHost {
    pub(super) fn locks(&self, id: &StoreId) -> PathBuf {
        self.cache.join("locks").join(&id.0)
    }

    pub(super) fn slabs(&self) -> PathBuf {
        self.cache.join("slab")
    }

    /// Connect to the database of a store. One database holds the refs of one store.
    async fn database(&self, objects: &Arc<dyn Objects>, id: &StoreId, claim: bool) -> Result<PostgresRefs> {
        let url = self.postgres.clone().ok_or_else(|| {
            invalid("the refs of this store are in PostgreSQL, so TL_POSTGRES_URL has to name it")
        })?;
        let config = PostgresRefsConfig { url, max_conns: CONNECTIONS };
        let refs = PostgresRefs::connect(&config, objects.clone()).await?;
        let key = RefKeys::control("store");
        let mut state = refs.get(&key).await?;
        if state.body.is_none() && claim {
            let body = Bytes::from(id.0.clone().into_bytes());
            refs.cas(&key, state.token.as_ref(), Some(body)).await?;
            state = refs.get(&key).await?;
        }
        match state.body {
            Some(body) if body != id.0.as_bytes() => {
                Err(invalid("the database at TL_POSTGRES_URL holds the refs of another store"))
            }
            _ => Ok(refs),
        }
    }
}

/// Whether nothing at all is in `refs`: no branch, and also no secret, token, tag or pin.
async fn unused(refs: &ObjectRefs) -> Result<bool> {
    const PAGE: usize = 1000;
    let mut after: Option<String> = None;
    loop {
        let page = refs.list(RefKeys::all(), after.as_deref(), PAGE).await?;
        if page.iter().any(|entry| entry.state.body.is_some() && entry.key != RefKeys::migrated_to()) {
            return Ok(false);
        }
        match page.last().filter(|_| page.len() == PAGE) {
            Some(last) => after = Some(last.key.clone()),
            None => return Ok(true),
        }
    }
}

impl ProjectStore {
    /// Open the store, and create it if there is none.
    pub async fn open(place: Place, host: &StoreHost) -> Result<Self> {
        let (store, moved) = Self::attach(place, host).await?;
        if moved.as_deref() == Some(REMOVED.as_bytes()) {
            return Err(invalid("this store is deleted in part, finish that with tl store rm"));
        }
        match home(moved.as_deref()) {
            Some(RefsBackend::Object) => Ok(store),
            Some(RefsBackend::Postgres) => {
                let refs = Arc::new(host.database(&store.objects, &store.id, true).await?);
                Ok(Self { refs, backend: RefsBackend::Postgres, ..store })
            }
            None => Err(invalid("the refs of this store are in a place that this version does not know")),
        }
    }

    /// The store with its refs in object storage, and where they are instead.
    pub(super) async fn attach(place: Place, host: &StoreHost) -> Result<(Self, Option<Bytes>)> {
        let header = match place.header()? {
            Some(header) => header,
            None => place.create().await?,
        };
        let id = StoreId(header.store_id);
        let objects = place.objects(host, &id)?;
        let refs = Arc::new(ObjectRefs::new(objects.clone()));
        // A cutover leaves the name of the new backend behind the closed one.
        let moved = refs.get(RefKeys::migrated_to()).await?.body;
        let store = Self { id, place, backend: RefsBackend::Object, host: host.clone(), objects, refs };
        Ok((store, moved))
    }

    /// Keep the refs of a store in PostgreSQL that has none yet.
    pub async fn start_on_postgres(self) -> Result<Self> {
        if self.backend == RefsBackend::Postgres {
            return Ok(self);
        }
        let used = || {
            invalid(
                "this store has branches, secrets or other state in object storage, move it with tl store \
                 migrate-refs --to postgres",
            )
        };
        let own = ObjectRefs::new(self.objects.clone());
        if !unused(&own).await? {
            return Err(used());
        }
        // Reach the database first, or the store would be closed for nothing.
        let refs = self.host.database(&self.objects, &self.id, true).await?;
        own.fence("postgres").await?;
        // Behind the fence nobody can add anything that this would miss.
        if !unused(&own).await? {
            self.reopen_refs().await?;
            return Err(used());
        }
        Ok(Self { refs: Arc::new(refs), backend: RefsBackend::Postgres, ..self })
    }

    /// Take the fence away that `ObjectRefs::fence` put up.
    pub(super) async fn reopen_refs(&self) -> Result<()> {
        let (own, fence) = (ObjectRefs::new(self.objects.clone()), RefKeys::migrated_to());
        let state = own.get(fence).await?;
        if state.body.is_some() && !own.cas(fence, state.token.as_ref(), None).await? {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    pub fn objects(&self) -> &Arc<dyn Objects> {
        &self.objects
    }

    pub fn refs(&self) -> &Arc<dyn Refs> {
        &self.refs
    }

    pub(super) fn host(&self) -> &StoreHost {
        &self.host
    }

    /// Everything that an engine needs from this store.
    pub fn stores(&self, with: StoreUse) -> Result<EngineStores> {
        let StoreUse { free, mesh, inputs, scratch } = with;
        // A segment for each file is the least that works.
        let least = (RING * SEGMENT) as u64;
        let slab = SlabConfig {
            dir: self.host.slabs(),
            store_id: self.id.clone(),
            max_bytes: (free / 10).min(SLAB) / least * least,
            ring_files: RING,
            segment_bytes: SEGMENT,
        };
        EngineStores::open(StoresConfig {
            objects: self.objects.clone(),
            refs: self.refs.clone(),
            storage: StorageConfig { slab },
            peers: mesh.map(|mesh| mesh as Arc<dyn PeerFetcher>),
            inputs,
            scratch,
        })
    }

    /// Fail if the storage of the store does not answer or lost it.
    pub async fn check(&self) -> Result<()> {
        let header = self.objects.head(HEADER).await?;
        header.map(drop).ok_or_else(|| Error::NotFound(format!("the store lost its {HEADER}")))
    }

    /// The clock of the storage, which all writers share.
    pub async fn server_time_ms(&self) -> Result<u64> {
        self.objects.server_time_ms().await
    }

    pub async fn retention(&self) -> Result<GcPolicy> {
        match self.refs.get(RefKeys::config()).await?.body {
            None => Ok(GcPolicy::default()),
            Some(body) => serde_json::from_slice(&body).map_err(runtime),
        }
    }

    pub async fn set_retention(&self, policy: &GcPolicy) -> Result<()> {
        let body = Bytes::from(serde_json::to_vec(policy).map_err(runtime)?);
        for _ in 0..16 {
            let state = self.refs.get(RefKeys::config()).await?;
            if self.refs.cas(RefKeys::config(), state.token.as_ref(), Some(body.clone())).await? {
                return Ok(());
            }
        }
        Err(Error::PlanStale)
    }
}

#[async_trait]
impl RefsOpener for ProjectStore {
    async fn open(&self, backend: RefsBackend) -> Result<Arc<dyn MigratableRefs>> {
        Ok(match backend {
            RefsBackend::Object => Arc::new(ObjectRefs::new(self.objects.clone())),
            RefsBackend::Postgres => Arc::new(self.host.database(&self.objects, &self.id, false).await?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host(dir: &Path) -> StoreHost {
        StoreHost { cache: dir.join("cache"), postgres: None }
    }

    #[tokio::test]
    async fn control_state_in_object_storage_is_never_left_behind() {
        let dir = tempfile::tempdir().unwrap();
        let (place, host) = (Place::Disk(dir.path().join("store")), host(dir.path()));
        let open = || ProjectStore::open(place.clone(), &host);
        for key in [RefKeys::control("secrets"), RefKeys::tag("a"), RefKeys::pin("p"), RefKeys::head("main")]
        {
            let store = open().await.unwrap();
            assert!(store.refs.cas(&key, None, Some(Bytes::from_static(b"x"))).await.unwrap());
            let refused = store.start_on_postgres().await.err().unwrap().to_string();
            assert!(refused.contains("migrate-refs"), "{key}: {refused}");
            let store = open().await.unwrap();
            let state = store.refs.get(&key).await.unwrap();
            assert!(state.body.is_some(), "the refs are still open");
            store.refs.cas(&key, state.token.as_ref(), None).await.unwrap();
        }
        // Without any state, the database is the only thing in the way.
        let refused = open().await.unwrap().start_on_postgres().await.err().unwrap().to_string();
        assert!(refused.contains("TL_POSTGRES_URL"), "{refused}");
        assert_eq!(open().await.unwrap().backend, RefsBackend::Object);
    }
}
