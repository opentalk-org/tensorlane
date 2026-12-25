//! Project-owned bindings for reads. The host passes a trusted principal
//! and typed arguments. Only the owner sees the catalog and source handles.
use std::{path::PathBuf, sync::Arc};
use tl_api::{Health, Query};
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
mod access;
mod branches;
pub use branches::{BRANCH_WALK, BranchPages};
mod build;
pub use build::Build;
mod declarations;
pub use declarations::{Declaration, DeclarationKind, archived_declarations};
mod edit;
mod health;
mod impact;
pub(super) mod inputs;
pub use inputs::LocalLimits;
mod observation;
mod online;
mod predicates;
mod pull;
mod query;
mod repeat;
use query::bindings;
mod preview;
mod run;
mod schedule;
mod service;
pub use service::StartActor;
mod source;
mod storage;
mod streaming;
mod upkeep;
pub use source::{StoreTransfer, UploadNode};
mod summary;
mod trace;
mod workbench;
pub use observation::HistoryPages;
pub use repeat::Turn;
pub use run::{Admission, ComputeSlot, Launch};
const QUERY_SLOTS: usize = 8;
use tl_pack::{ArtifactReader, Scoped};
use tl_repo::GitRepository;
use tl_run::{Caller, StoreId};
use tl_sql::{Batches, CatalogView, PreparedQuery};
use tl_store::{QueryAccess, ReadSnapshot, SignedReads, Store};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// Worker bound by the deployment. Queries carry no owner or catalog capability.
pub type QueryNode<S> =
    Arc<dyn Fn(PreparedQuery, Vec<CatalogView>, QueryAccess<S>) -> Result<Batches> + Send + Sync>;

pub struct Project<S> {
    cleanup: Option<Arc<tl_store::Cleanup>>,
    store: Store<S>,
    repository: PathBuf,
    store_directory: PathBuf,
    launch: Option<run::Placement<S>>,
    worker_limit: usize,
    local_limits: Option<LocalLimits>,
    remote_probe: Option<inputs::Probe>,
    inventory: Option<health::Inventory>,
    actor: Option<StartActor<S>>,
    slots: Arc<Semaphore>,
    crowd: crate::Crowd,
    budget: run::budget::Budget,
    admissions: Arc<Semaphore>,
    runs: observation::Runs,
    upload: Option<UploadNode>,
    sql: Option<QueryNode<S>>,
    syntax: tl_leaf::PythonSyntax,
    editors: workbench::Editors,
    local: run::LocalChanges,
    accounting: storage::Accounting,
    repeats: repeat::Repeats,
    queries: Arc<Semaphore>,
    state: watch::Sender<Health>,
    streaming: streaming::StreamingState,
    online: online::OnlineState,
}

type Foreign = Vec<(String, String, AssignedQuery)>;
type QueryScope = (Option<(Option<String>, tl_run::CommitId)>, Option<String>, Foreign);
type AssignedQuery = tl_job::QueryAssignment<(Query, Vec<CatalogView>, tl_store::IssuedGrants)>;

pub use query::{QueryResult, authorize_query};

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
    /// Who waits for a slot of this owner.
    pub fn crowd(&self) -> &crate::Crowd {
        &self.crowd
    }

    /// The checkout this owner reads sources from.
    pub fn repository(&self) -> &std::path::Path {
        &self.repository
    }

    pub fn new(store: Store<S>, repository: PathBuf, store_directory: PathBuf) -> Result<Self> {
        let term = store.head("main")?.owner_term;
        let state =
            Health { store: store.store().clone(), owner_term: term, active_queries: 0, active_runs: 0 };
        Ok(Self {
            store,
            repository,
            store_directory,
            launch: None,
            actor: None,
            slots: Arc::new(Semaphore::new(0)),
            crowd: Default::default(),
            budget: Default::default(),
            worker_limit: 0,
            local_limits: None,
            remote_probe: None,
            inventory: None,
            admissions: Arc::new(Semaphore::new(run::ADMISSIONS)),
            cleanup: None,
            runs: Default::default(),
            syntax: Default::default(),
            editors: Default::default(),
            local: Default::default(),
            accounting: Default::default(),
            repeats: Default::default(),
            upload: None,
            sql: None,
            queries: Arc::new(Semaphore::new(QUERY_SLOTS)),
            state: watch::channel(state).0,
            streaming: Default::default(),
            online: Default::default(),
        })
    }

    pub fn with_query_node(mut self, query: QueryNode<S>) -> Self {
        self.sql = Some(query);
        self
    }

    pub fn store(&self) -> &StoreId {
        self.store.store()
    }

    /// The catalog handle, for a hosted server retiring this store.
    pub fn catalog(&self) -> &Store<S> {
        &self.store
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
        self.query(caller, branch, request, None).await.map(|(_, result)| result)
    }

    /// A query with its snapshot. `read` pins one commit for row inspection;
    /// without it the query reads the branch head exactly like `tl sql`.
    pub async fn inspect(
        &self,
        caller: &Caller,
        branch: String,
        request: Query,
        read: Option<tl_api::Inspection>,
    ) -> Result<(tl_api::Snapshot, QueryResult)> {
        self.query(caller, branch, request, read).await
    }

    async fn query(
        &self,
        caller: &Caller,
        branch: String,
        request: Query,
        read: Option<tl_api::Inspection>,
    ) -> Result<(tl_api::Snapshot, QueryResult)> {
        let sql = self.sql.clone();
        self.bind_query(caller, branch, request, read, Default::default(), move |_, parsed, views, access| {
            sql.ok_or_else(|| runtime("no query node joined"))?(parsed, views, access)
        })
        .await
    }

    async fn authorized_query(
        &self,
        caller: &Caller,
        branch: String,
        request: Query,
        read: Option<tl_api::Inspection>,
        scope: QueryScope,
    ) -> Result<(tl_api::Snapshot, QueryResult<AssignedQuery>)>
    where
        QueryAccess<S>: SignedReads,
    {
        let exporting = scope.1.is_some();
        self.bind_query(caller, branch, request, read, scope, move |request, parsed, mut views, access| {
            let mut grants = access.signed()?;
            if exporting {
                grants.reads.require_materialized()?;
            }
            if let Some((root, keys)) = parsed.partition_root(&views)
                && let Some((sources, aligned)) = tl_sql::scan_sources(&views, &root)
            {
                if !aligned {
                    grants.allow_ranges(root, keys);
                } else if grants.allow_aligned_ranges(root.clone(), keys, sources) {
                    tl_sql::allow_block_subset(&mut views, &root)?;
                }
            }
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(runtime)?;
            Ok(tl_job::QueryAssignment {
                id: uuid::Uuid::new_v4().to_string(),
                expires_at_s: now.as_secs() + 900,
                request: (request, views, grants),
            })
        })
        .await
    }

    async fn bind_query<T: Send + 'static>(
        &self,
        caller: &Caller,
        branch: String,
        request: Query,
        read: Option<tl_api::Inspection>,
        (pin, shared, foreign): QueryScope,
        dispatch: impl FnOnce(Query, PreparedQuery, Vec<CatalogView>, QueryAccess<S>) -> Result<T>
        + Send
        + 'static,
    ) -> Result<(tl_api::Snapshot, QueryResult<T>)> {
        if read.is_some() && pin.is_some() {
            return Err(invalid("inspection requires a single local snapshot"));
        }
        if let Some(read) = &read
            && read.trace_column.is_some()
            && (!read.trace || read.block.is_none() || read.position.is_none())
        {
            return Err(invalid("column trace requires a single row position"));
        }
        self.known(caller)?;
        let scope = caller.scope.clone();
        scope.branch(&branch)?;
        repo_path(&branch)?;
        if branch.starts_with("failed/") {
            return Err(invalid("expected a successful data branch"));
        }
        let active = self.reserve().await?;
        let store = self.store.clone();
        let repository = self.archives();
        let inventory = self.inventory.clone();
        // Keep the reservation in the task even if its client departs during
        // a blocking Git or catalog read. Never block a session's I/O loop.
        tokio::task::spawn_blocking(move || {
            let snapshot = Arc::new(match &read {
                Some(r) => store.history().read_at(&branch, Some(&r.commit), r.live)?,
                None => {
                    let commit = pin.as_ref().map(|(_, id)| id);
                    store.history().read_at(&branch, commit.map(String::as_str), false)?
                }
            });
            let mut info = tl_api::Snapshot::default();
            let query = PreparedQuery::parse(&request)?;
            query::permitted(&scope, &query, read.as_ref(), pin.as_ref())?;
            if let Some(table) = &shared
                && (query.needs_writers() || query.tables().ne([(None, table.as_str())]))
            {
                return Err(Error::PermissionDenied("query outside shared table".into()));
            }
            let mut versions = Map::new();
            for (alias, name) in query.tables() {
                versions.entry(alias).or_insert_with(Vec::new).push(name);
            }
            let remote = Self::foreign_inputs(&store, &query, &mut versions, foreign)?;
            if let Some((alias, _)) = &pin
                && (versions.len() != 1 || !versions.contains_key(&alias.as_deref()))
            {
                return Err(invalid("expected one fetched SQL origin"));
            }
            let (names, system): (Vec<_>, Vec<_>) =
                versions.remove(&None).unwrap_or_default().into_iter().partition(|name| name.contains(':'));
            if read.is_some() && !versions.is_empty() {
                return Err(invalid("inspection is confined to the selected snapshot"));
            }
            if !system.is_empty()
                && (pin.is_some()
                    || read.as_ref().is_some_and(|r| {
                        !names.is_empty() || r.trace || r.block.is_some() || r.position.is_some()
                    }))
            {
                return Err(invalid("expected a standalone local catalog inspection"));
            }
            if !remote.is_empty() && !names.is_empty() && snapshot.base().destination.is_none() {
                return Err(invalid(
                    "missing local table, expected one fetched SQL origin or stored local inputs",
                ));
            }
            let (mut views, mut access) = bindings(
                &store,
                &snapshot,
                &repository,
                names,
                Some(&query),
                read.as_ref().map(|r| (r, &mut info)),
            )?;
            if !query.needs_identities() {
                access.omit_identities();
            }
            if !system.is_empty() {
                let (commit, inputs) = store.history().grant_system(
                    &mut access,
                    system,
                    read.as_ref().map(|_| branch.as_str()),
                )?;
                if inputs.contains_key("workers")
                    && snapshot.base().destination.is_some()
                    && let Some(nodes) = inventory
                {
                    access.describe_workers(nodes()?)?;
                }
                let tables = inputs.into_iter().map(|(n, (key, s))| (n, (key, s.into()))).collect();
                views.push(CatalogView { store: store.store().clone(), commit, alias: None, tables });
            }
            for (alias, names) in versions {
                let name = alias.ok_or(Error::PlanStale)?;
                if name.starts_with("failed/") {
                    return Err(invalid("expected a successful data branch"));
                }
                if pin.is_none()
                    && (name.contains(':') || name.len() == 64)
                    && let Some((commit, offline)) = access.offline(name, &names)?
                {
                    let tables = offline
                        .into_iter()
                        .map(|(k, view)| Ok((k, tl_sql::InputSchema::bind(view, None)?)))
                        .collect::<Result<_>>()?;
                    views.push(CatalogView {
                        store: store.store().clone(),
                        commit,
                        alias: Some(name.into()),
                        tables,
                    });
                    continue;
                }
                // Explicit qualifiers naming the default branch must see the
                // very same tip, even if a writer has advanced it meanwhile.
                let pinned = if pin.is_some() || name == branch {
                    snapshot.clone()
                } else {
                    Arc::new(store.history().read_version(name).map_err(|e| match e {
                        Error::VersionGone(_) => Error::VersionGone(format!("unknown SQL input {name}")),
                        other => other,
                    })?)
                };
                let (extra, grant) = bindings(&store, &pinned, &repository, names, Some(&query), None)?;
                access.include(grant)?;
                views.extend(extra.into_iter().map(|view| CatalogView { alias: Some(name.into()), ..view }));
            }
            authorize_query(store.store(), &access, &views)?;
            for (prefix, view, grants) in remote {
                access.include_remote(&prefix, grants)?;
                views.push(view);
            }
            if let Some(range) = query.predicate_range(&views)
                && let Some((sources, _)) = tl_sql::scan_sources(&views, &range.root)
                && access.prune(&range.root, range.column, range.values, &sources)?
            {
                tl_sql::allow_block_subset(&mut views, &range.root)?;
            }
            let media = read.as_ref().map(|_| access.media_grant());
            let computed = query.computed().cloned();
            let batches = dispatch(request, query, views, access)?;
            Ok((info, QueryResult { batches, media, computed, _snapshot: snapshot, _active: active }))
        })
        .await
        .map_err(|_| runtime("query binding task failed"))?
    }
}
