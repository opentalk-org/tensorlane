use crate::{Head, payload::Payloads};
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tl_core::{Error, Hash, Map, Result, digest, invalid, repo_path};
use tl_db::{Backend, Database, DatabaseStats, Relation, Transaction};
use tl_pack::Scoped;
use tl_run::{CommitId, StoreId};
use tl_storage::ObjectStore;
use uuid::Uuid;

/// Proof that a transaction runs under the current owner term. Only an
/// `Owner` transaction hands one out: it has no public constructor and
/// cannot be deserialized outside this crate.
#[derive(Clone)]
pub struct Fence(Record);

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    id: StoreId,
    term: u64,
    epoch: u64,
    grants: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    configured: bool,
}
/// The owner recorded in a catalog that another process may hold, for
/// read-only observers. It authorizes nothing: no transaction accepts it.
#[derive(Deserialize)]
pub struct LastOwner {
    #[serde(rename = "id")]
    pub store: StoreId,
    pub term: u64,
}

#[derive(Serialize, Deserialize, Default)]
pub struct Branch {
    pub commit: Option<CommitId>,
    pub generation: u64,
    pub updated_at: u64,
}

#[derive(Clone)]
pub struct Owner<S> {
    pub(crate) payloads: Payloads<S>,
    pub(crate) policies: Arc<Map<Hash, tl_catalog::OperationPolicy>>,
    pub(crate) readers: Arc<tokio::sync::RwLock<()>>,
    db: Arc<Backend>,
    fence: Fence,
    // The exclusive database lock fixes the store and owner term for the
    // lifetime of every clone. Only revocation can change their read grants.
    current_grants: Arc<AtomicU64>,
    /// L0 value-index rows waiting for the next result pack.
    pub(crate) values: crate::values::PendingValues,
}
impl<S> Scoped for Owner<S> {
    fn store(&self) -> &StoreId {
        &self.fence.0.id
    }
}

impl<S: ObjectStore> Owner<S> {
    pub fn create(directory: impl AsRef<Path>, objects: S) -> Result<Self> {
        let path = directory.as_ref();
        std::fs::create_dir(path).map_err(|_| invalid("create requires a new catalog directory"))?;
        Self::attach(path, Backend::connect(path, true)?, objects, true)
    }
    pub fn open(directory: impl AsRef<Path>, objects: S) -> Result<Self> {
        let path = directory.as_ref();
        Self::attach(path, Backend::connect(path, false)?, objects, false)
    }
    /// Only the purge of a retired store may reopen it.
    pub fn open_retired(directory: &Path, objects: S) -> Result<Self> {
        Self::attach_as(directory, Backend::connect(directory, false)?, objects, false, true)
    }
    pub(crate) fn attach(dir: &Path, db: Backend, objects: S, create: bool) -> Result<Self> {
        Self::attach_as(dir, db, objects, create, false)
    }
    /// `retired`: only the purge of a retired store (`retire`) may open it.
    pub(crate) fn attach_as(
        dir: &Path,
        db: Backend,
        objects: S,
        create: bool,
        retired: bool,
    ) -> Result<Self> {
        let zone = objects.zone();
        let (fence, policies) = db.transaction(true, |tx| {
            if !create && (tx.lookup(Relation::Authority, crate::owner::RETIREMENT)?.is_some() != retired) {
                return Err(invalid(if retired {
                    "this store is not retired"
                } else {
                    "this store is retired and its removal is unfinished; run `tl store rm` to finish it"
                }));
            }
            // The namespace excludes credentials. Validate it before advancing
            // the owner term or attempting recovery against a different bucket.
            // A switch between disk and a bucket is a location change too, so
            // report that actionable error before comparing provider regions.
            if create {
                if let Some(bucket) = objects.namespace() {
                    tx.put(Relation::Authority, "payload-location", &bucket)?;
                }
            } else if tx.get::<String>(Relation::Authority, "payload-location")?.as_deref()
                != objects.namespace()
            {
                return Err(invalid(
                    "payload location differs from catalog, check R2 settings or use a new --store",
                ));
            }
            if let Some(prior) = tx.get::<String>(Relation::Authority, "payload-zone")? {
                if prior != zone {
                    return Err(invalid("payload provider or region differs from catalog"));
                }
            } else {
                tx.put(Relation::Authority, "payload-zone", &zone)?;
            }
            let mut fence = if create {
                tx.save(Relation::Authority, "active-index", &[])?;
                Fence(Record {
                    id: StoreId(Uuid::new_v4().to_string()),
                    term: 0,
                    epoch: 1,
                    grants: 1,
                    configured: false,
                })
            } else {
                load_fence(tx)?
            };
            fence.0.term = fence.0.term.checked_add(1).ok_or(Error::PlanStale)?;
            fence.save(tx)?;
            let policies = if !fence.0.configured {
                Map::new()
            } else {
                tx.get(Relation::Authority, "operation-policies")?.ok_or(Error::PlanStale)?
            };
            Ok((fence, policies))
        })?;
        let current_grants = Arc::new(AtomicU64::new(fence.0.grants));
        Ok(Self {
            payloads: Payloads::new(dir, objects, zone),
            policies: Arc::new(policies),
            readers: Arc::default(),
            db: Arc::new(db),
            fence,
            current_grants,
            values: Default::default(),
        })
    }
}
impl<S> Owner<S> {
    pub fn payloads(&self) -> &Payloads<S> {
        &self.payloads
    }
    /// Held shared by every open read and exclusively by deletions.
    pub fn readers(&self) -> &Arc<tokio::sync::RwLock<()>> {
        &self.readers
    }
    pub fn policies(&self) -> &Arc<Map<Hash, tl_catalog::OperationPolicy>> {
        &self.policies
    }
    pub fn values(&self) -> &crate::values::PendingValues {
        &self.values
    }
    /// Keep payloads this handle reads on local disk, or stop doing so.
    pub fn set_residency(&mut self, mode: Option<bool>) {
        self.payloads.residency.mode = mode;
    }
    /// Read each physical extent once among the readers of this handle.
    pub fn scope_flights(&mut self) {
        self.payloads.flights = self.payloads.flights.scoped();
    }
    pub fn zone(&self) -> &str {
        &self.payloads.zone
    }

    pub fn replication_status(&self) -> Result<bool> {
        if let Backend::Postgres(db) = &*self.db {
            db.check_replication()?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn replicated(&self) -> bool {
        matches!(&*self.db, Backend::Postgres(_))
    }

    /// Configure only on the exclusive owner, before granting any sessions.
    /// The caller attests to purity and replay safety of each executable.
    pub fn set_operation_policies(&mut self, policies: Map<Hash, tl_catalog::OperationPolicy>) -> Result<()> {
        if Arc::get_mut(&mut self.db).is_none() {
            return Err(invalid("operation policies require an exclusive owner"));
        }
        if policies.keys().any(|key| key.len() != 64 || !key.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err(invalid("expected explicit operation hashes"));
        }
        if policies.values().any(|op| op.retention.as_ref().is_some_and(|price| !price.valid())) {
            return Err(invalid("expected finite nonnegative retention prices"));
        }
        // Change the planning fence atomically with the owner configuration.
        self.fence = self.write(|tx, f| {
            let mut next = f.clone();
            next.0.term = next.0.term.checked_add(1).ok_or(Error::PlanStale)?;
            next.0.configured = !policies.is_empty();
            if next.0.configured {
                tx.put(Relation::Authority, "operation-policies", &policies)?;
            } else {
                tx.remove(Relation::Authority, "operation-policies")?;
            }
            next.save(tx)?;
            Ok(next)
        })?;
        self.policies = Arc::new(policies);
        Ok(())
    }

    /// Buffered results can be delivered without another catalog transaction.
    pub fn check_grants(&self) -> Result<()> {
        if self.fence.0.grants != self.current_grants.load(Ordering::Acquire)
            || matches!(&*self.db, Backend::Postgres(db) if !db.online())
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    pub fn stats(&self) -> DatabaseStats {
        self.db.stats()
    }
    pub fn head(&self, branch: &str) -> Result<Head> {
        self.read(|tx, f| f.head(tx, branch))
    }
    pub fn read<T>(&self, work: impl FnOnce(&dyn Transaction, &Fence) -> Result<T>) -> Result<T> {
        self.transaction(false, work)
    }
    pub fn write<T>(&self, work: impl FnOnce(&dyn Transaction, &Fence) -> Result<T>) -> Result<T> {
        self.transaction(true, work)
    }
    fn transaction<T>(
        &self,
        write: bool,
        work: impl FnOnce(&dyn Transaction, &Fence) -> Result<T>,
    ) -> Result<T> {
        self.db.transaction(write, |tx| {
            let current = load_fence(tx)?;
            if current.0.id != self.fence.0.id
                || current.0.term != self.fence.0.term
                || current.0.grants != self.fence.0.grants
            {
                return Err(Error::PlanStale);
            }
            work(tx, &current)
        })
    }
}
fn load_fence(tx: &dyn Transaction) -> Result<Fence> {
    Fence::load(tx)?.ok_or_else(|| invalid("missing catalog owner"))
}
impl Fence {
    pub(crate) fn load(tx: &dyn Transaction) -> Result<Option<Self>> {
        Ok(tx.get(Relation::Authority, "owner")?.map(Self))
    }
    pub(crate) fn save(&self, tx: &dyn Transaction) -> Result<()> {
        tx.put(Relation::Authority, "owner", &self.0)
    }
    pub(crate) fn advance_epoch(&mut self) -> Result<()> {
        self.0.epoch = self.0.epoch.checked_add(1).ok_or(Error::PlanStale)?;
        Ok(())
    }
    pub fn id(&self) -> &StoreId {
        &self.0.id
    }
    pub fn term(&self) -> u64 {
        self.0.term
    }
    pub fn epoch(&self) -> u64 {
        self.0.epoch
    }
    pub fn authorization(&self) -> tl_core::Hash {
        digest("owner", [&self.0.id.0, &self.0.grants.to_string()])
    }
    pub fn head(&self, tx: &dyn Transaction, name: &str) -> Result<Head> {
        repo_path(name)?;
        let entry: Branch = tx.get(Relation::Branch, name)?.unwrap_or_default();
        Ok(Head {
            authorization: self.authorization(),
            branch: name.into(),
            expected: entry.commit,
            generation: entry.generation,
            owner_term: self.0.term,
            eviction_epoch: self.0.epoch,
        })
    }
}

impl Owner<tl_storage::Local> {
    pub fn traffic(&self) -> tl_storage::Traffic {
        self.payloads.objects.traffic()
    }
}
impl<S: ObjectStore> Owner<S> {
    /// A restored authority must never reissue a post-watermark grant.
    /// Keep terminal records readable without reviving previously revoked runs.
    pub fn rotate_authority(&mut self) -> Result<()> {
        if Arc::get_mut(&mut self.db).is_none() {
            return Err(invalid("authority rotation requires exclusive ownership"));
        }
        self.fence = self.write(|tx, f| {
            let mut next = f.clone();
            next.0.grants = Uuid::new_v4().as_u64_pair().1;
            let (old, new) = (f.authorization(), next.authorization());
            let mut after = String::new();
            loop {
                let keys = tx.page(Relation::Run, "", &after)?;
                if keys.is_empty() {
                    break;
                }
                for key in keys {
                    let mut run: crate::run::Run = tx.get(Relation::Run, &key)?.ok_or(Error::PlanStale)?;
                    if run.head.authorization == old {
                        run.head.authorization.clone_from(&new);
                        tx.put(Relation::Run, &key, &run)?;
                    }
                    after = key;
                }
            }
            next.save(tx)?;
            Ok(next)
        })?;
        self.current_grants.store(self.fence.0.grants, Ordering::Release);
        Ok(())
    }

    /// Advance the owner term and revoke every grant together with `work`,
    /// in one transaction. Every other handle (they share the grant counter),
    /// lease and grant of the old fence is stale afterwards.
    pub fn advance_fence(&mut self, work: impl FnOnce(&dyn Transaction) -> Result<()>) -> Result<()> {
        self.fence = self.write(|tx, f| {
            let mut next = f.clone();
            next.0.term = next.0.term.checked_add(1).ok_or(Error::PlanStale)?;
            next.0.grants = next.0.grants.checked_add(1).ok_or(Error::PlanStale)?;
            work(tx)?;
            next.save(tx)?;
            Ok(next)
        })?;
        self.current_grants.store(self.fence.0.grants, Ordering::Release);
        Ok(())
    }

    /// Revoke previously issued capabilities. Outstanding operations retain their original fence.
    pub fn revoke(&mut self) -> Result<()> {
        self.fence = self.write(|tx, f| {
            let mut next = f.clone();
            next.0.grants = next.0.grants.checked_add(1).ok_or(Error::PlanStale)?;
            next.save(tx)?;
            Ok(next)
        })?;
        self.current_grants.store(self.fence.0.grants, Ordering::Release);
        Ok(())
    }
}

impl<S: ObjectStore> Owner<S> {
    /// The address of the bucket that holds the payloads, if any.
    pub fn bucket(&self) -> Option<&str> {
        self.payloads.objects.namespace()
    }

    /// Only the owner can probe storage. A scoped reader cannot list payloads.
    pub async fn check_access(&self) -> Result<()> {
        self.check_grants()?;
        // Never list a local directory. Its listing cost grows with the store.
        // Remote credentials are exercised only under this store's own prefix.
        if self.payloads.objects.namespace().is_some() {
            self.payloads.objects.list(&format!("{}/", self.store()), None, 1).await?;
            self.check_grants()?;
        }
        Ok(())
    }
}

pub const RETIREMENT: &str = "retirement";
