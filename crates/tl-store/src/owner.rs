use crate::{
    Head, Scoped,
    db::{Backend, Database, DatabaseStats, Relation, Transaction},
};
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tl_core::{Error, Hash, Map, Result, digest, invalid, repo_path};
use tl_run::{CommitId, StoreId};
use tl_storage::ObjectStore;
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Fence {
    pub id: StoreId,
    pub term: u64,
    pub epoch: u64,
    pub grants: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    configured: bool,
}
#[derive(Serialize, Deserialize, Default)]
pub(crate) struct Branch {
    pub commit: Option<CommitId>,
    pub generation: u64,
    pub updated_at: u64,
}

#[derive(Clone)]
pub struct Store<S> {
    pub(crate) policies: Arc<Map<Hash, tl_catalog::OperationPolicy>>,
    pub(crate) objects: S,
    pub(crate) readers: Arc<tokio::sync::RwLock<()>>,
    db: Arc<Backend>,
    fence: Fence,
    // The exclusive database lock fixes the store and owner term for the
    // lifetime of every clone. Only revocation can change their read grants.
    current_grants: Arc<AtomicU64>,
    pub(crate) writers: crate::data::Writers,
}
impl<S> Scoped for Store<S> {
    fn store(&self) -> &StoreId {
        &self.fence.id
    }
}

impl<S: ObjectStore> Store<S> {
    pub fn create(directory: impl AsRef<Path>, objects: S) -> Result<Self> {
        let path = directory.as_ref();
        std::fs::create_dir(path).map_err(|_| invalid("create requires a new catalog directory"))?;
        Self::attach(Backend::connect(path, true)?, objects, true)
    }
    pub fn open(directory: impl AsRef<Path>, objects: S) -> Result<Self> {
        Self::attach(Backend::connect(directory.as_ref(), false)?, objects, false)
    }
    fn attach(db: Backend, objects: S, create: bool) -> Result<Self> {
        let (fence, policies) = db.transaction(true, |tx| {
            let mut fence = if create {
                tx.save(Relation::Authority, "active-index", &[])?;
                Fence {
                    id: StoreId(Uuid::new_v4().to_string()),
                    term: 0,
                    epoch: 1,
                    grants: 1,
                    configured: false,
                }
            } else {
                load_fence(tx)?
            };
            fence.term = fence.term.checked_add(1).ok_or(Error::PlanStale)?;
            tx.put(Relation::Authority, "owner", &fence)?;
            let policies = if !fence.configured {
                Map::new()
            } else {
                tx.get(Relation::Authority, "operation-policies")?.ok_or(Error::PlanStale)?
            };
            Ok((fence, policies))
        })?;
        let current_grants = Arc::new(AtomicU64::new(fence.grants));
        Ok(Self {
            objects,
            policies: Arc::new(policies),
            readers: Arc::default(),
            db: Arc::new(db),
            fence,
            current_grants,
            writers: Default::default(),
        })
    }
}
impl<S> Store<S> {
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
            next.term = next.term.checked_add(1).ok_or(Error::PlanStale)?;
            next.configured = !policies.is_empty();
            if next.configured {
                tx.put(Relation::Authority, "operation-policies", &policies)?;
            } else {
                tx.remove(Relation::Authority, "operation-policies")?;
            }
            tx.put(Relation::Authority, "owner", &next)?;
            Ok(next)
        })?;
        self.policies = Arc::new(policies);
        Ok(())
    }

    /// Buffered results can be delivered without another catalog transaction.
    pub(crate) fn check_grants(&self) -> Result<()> {
        if self.fence.grants != self.current_grants.load(Ordering::Acquire) {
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
    pub(crate) fn read<T>(&self, work: impl FnOnce(&dyn Transaction, &Fence) -> Result<T>) -> Result<T> {
        self.db.transaction(false, |tx| {
            let current = load_fence(tx)?;
            if self.fence.term != current.term
                || self.fence.id != current.id
                || self.fence.grants != current.grants
            {
                return Err(Error::PlanStale);
            }
            work(tx, &current)
        })
    }
    pub(crate) fn write<T>(&self, work: impl FnOnce(&dyn Transaction, &Fence) -> Result<T>) -> Result<T> {
        self.db.transaction(true, |tx| {
            let current = load_fence(tx)?;
            if current.id != self.fence.id
                || current.term != self.fence.term
                || current.grants != self.fence.grants
            {
                return Err(Error::PlanStale);
            }
            work(tx, &current)
        })
    }
}
fn load_fence(tx: &dyn Transaction) -> Result<Fence> {
    tx.get(Relation::Authority, "owner")?.ok_or_else(|| invalid("missing catalog owner"))
}
impl Fence {
    pub fn authorization(&self) -> tl_core::Hash {
        digest("owner", [&self.id.0, &self.grants.to_string()])
    }
    pub fn head(&self, tx: &dyn Transaction, name: &str) -> Result<Head> {
        repo_path(name)?;
        let entry: Branch = tx.get(Relation::Branch, name)?.unwrap_or_default();
        Ok(Head {
            authorization: self.authorization(),
            branch: name.into(),
            expected: entry.commit,
            generation: entry.generation,
            owner_term: self.term,
            eviction_epoch: self.epoch,
        })
    }
}

impl Store<tl_storage::Local> {
    pub fn traffic(&self) -> tl_storage::Traffic {
        self.objects.traffic()
    }
}
impl<S: ObjectStore> Store<S> {
    /// Revoke previously issued capabilities. Outstanding operations retain their original fence.
    pub fn revoke(&mut self) -> Result<()> {
        self.fence = self.write(|tx, f| {
            let mut next = f.clone();
            next.grants = next.grants.checked_add(1).ok_or(Error::PlanStale)?;
            tx.put(Relation::Authority, "owner", &next)?;
            Ok(next)
        })?;
        self.current_grants.store(self.fence.grants, Ordering::Release);
        Ok(())
    }
}
