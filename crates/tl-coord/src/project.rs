//! Project-owned bindings for reads. The host passes a trusted principal
//! and typed arguments. Only the owner sees the catalog and source handles.
use std::{path::PathBuf, sync::Arc};
use tl_api::{Health, Query};
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
pub(super) mod inputs;
mod predicates;
mod preview;
mod summary;
use tl_repo::GitRepository;
use tl_run::{Caller, StoreId};
use tl_sql::{Batches, CatalogView, DataFusion, Engine};
use tl_store::{ArtifactReader, ReadSnapshot, Scoped, Store};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

pub struct Project<S> {
    store: Store<S>,
    repository: PathBuf,
    sql: DataFusion,
    syntax: tl_lang::PythonSyntax,
    queries: Arc<Semaphore>,
    state: watch::Sender<Health>,
}

pub struct QueryResult {
    batches: Batches,
    _snapshot: ReadSnapshot,
    _active: Active,
}

impl QueryResult {
    /// Borrow the stream together with its snapshot and admission permit.
    pub fn batches(&mut self) -> &mut Batches {
        &mut self.batches
    }
}

pub(super) fn check_views(store: &StoreId, views: &[CatalogView]) -> Result<()> {
    if views.iter().any(|view| &view.store != store) {
        return Err(Error::PermissionDenied("query view outside authorized store".into()));
    }
    Ok(())
}

struct Active {
    state: watch::Sender<Health>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Active {
    fn drop(&mut self) {
        self.state.send_modify(|s| s.active_queries -= 1);
    }
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub fn new(store: Store<S>, repository: PathBuf) -> Result<Self> {
        let term = store.head("main")?.owner_term;
        let state = Health { store: store.store().clone(), owner_term: term, active_queries: 0 };
        Ok(Self {
            store,
            repository,
            syntax: Default::default(),
            sql: DataFusion::new(256 << 20, 2)?,
            queries: Arc::new(Semaphore::new(8)),
            state: watch::channel(state).0,
        })
    }

    pub fn store(&self) -> &StoreId {
        self.store.store()
    }

    fn authorize(&self, caller: &Caller) -> Result<()> {
        if caller.principal.is_empty() || &caller.store != self.store() {
            return Err(Error::PermissionDenied("wrong project scope".into()));
        }
        Ok(())
    }

    /// Coalesced live snapshots. No catalog operations per watcher or update.
    pub fn health(&self, caller: &Caller) -> Result<watch::Receiver<Health>> {
        self.authorize(caller)?;
        Ok(self.state.subscribe())
    }

    async fn reserve(&self) -> Result<Active> {
        // Each session stream can contribute only one waiter. Leave it on
        // that stream so cancellation drops the reservation and no catalog
        // work or result buffers are acquired before capacity is available.
        let permit = self.queries.clone().acquire_owned().await.map_err(runtime)?;
        let active = Active { state: self.state.clone(), _permit: permit };
        self.state.send_modify(|s| s.active_queries += 1);
        Ok(active)
    }

    pub async fn sql(&self, caller: &Caller, branch: String, request: Query) -> Result<QueryResult> {
        self.authorize(caller)?;
        repo_path(&branch)?;
        if branch.starts_with("failed/") {
            return Err(invalid("expected a successful data branch"));
        }
        let active = self.reserve().await?;
        let store = self.store.clone();
        let repository = self.repository.clone();
        let sql = self.sql.clone();
        // Keep the reservation in the task even if its client departs during
        // a blocking Git or catalog read. Never block a session's I/O loop.
        tokio::task::spawn_blocking(move || {
            let snapshot = store.read_branch(&branch)?;
            let views = bindings(&store, &snapshot, repository)?;
            check_views(store.store(), &views)?;
            let batches =
                tokio::runtime::Handle::current()
                    .block_on(sql.query(request, &views, move |scan| store.scan(scan)))?;
            Ok(QueryResult { batches, _snapshot: snapshot, _active: active })
        })
        .await
        .map_err(|_| runtime("query binding task failed"))?
    }
}

fn bindings<S>(store: &Store<S>, snapshot: &ReadSnapshot, repository: PathBuf) -> Result<Vec<CatalogView>> {
    let base = snapshot.base();
    let manifest = &base.manifest;
    // An unborn branch has no table names, but literal SELECTs are valid.
    if base.destination.is_none() {
        return Ok(Vec::new());
    }
    let repo = GitRepository::open(&repository)?;
    let names = inputs::source_map(&repo, base)?.tables;
    let selected = names.values().map(|t| t.row.node.clone()).collect();
    let available = store.read_tables(snapshot, &selected)?;
    let mut tables = Map::new();
    for (name, table) in names {
        if table.ephemeral || !table.temp.is_empty() {
            continue;
        }
        let key = (table.row.node, table.row.port.unwrap_or_default());
        let Some(stored) = available.get(&key) else { continue };
        // One stored port must cover the whole projection. Never substitute
        // the base table for an unmaterialized extension or partial result.
        if stored.schema != table.schema
            || table.schema.iter().enumerate().any(|(i, field)| {
                table.columns.get(&field.name).is_none_or(|c| {
                    c.node != key.0 || c.port.as_deref().unwrap_or("") != key.1 || c.column != Some(i)
                })
            })
        {
            continue;
        }
        let root = stored.root.as_ref().ok_or(Error::PlanStale)?;
        tables.insert(name, (root.content.clone(), table.schema.into()));
    }
    Ok(vec![CatalogView { store: store.store().clone(), commit: manifest.id.clone(), alias: None, tables }])
}
