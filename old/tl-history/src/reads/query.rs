//! Authorized scans of the tables one query selected.
use crate::{
    history::history,
    reads::{ReadSnapshot, ReadTable, media::MediaGrant, window},
    system,
};
use std::sync::Arc;
use tl_core::{Error, Map, Result, Set};
use tl_graph::NodeId;
use tl_owner::Owner;
use tl_run::StoreId;
use tokio::sync::OwnedRwLockReadGuard;

/// Read-only access for one SQL assignment. Matching a content address outside
/// the selected ports is insufficient authority to read a table.
pub struct QueryAccess<S> {
    pub(crate) store: Owner<S>,
    pub(crate) _snapshot: Arc<ReadSnapshot>,
    pub(crate) tables: Map<(NodeId, String), ReadTable>,
    pub(crate) unmaterialized: Map<(NodeId, String), window::Unavailable>,
    pub(crate) roots: Set<tl_core::Hash>,
    pub(crate) inspection: Option<tl_pack::InspectionBudget>,
    pub(crate) window: Option<tl_table::Pruning>,
    pub(crate) media: Option<MediaGrant>,
    pub(crate) remote: Option<tl_table::IssuedGrants>,
    pub(crate) operations: Arc<system::Operations>,
    pub(crate) workers: Arc<Map<String, tl_run::NodeCapacity>>,
    /// Whether the query reads `_id`; see `IssuedGrants::queried`.
    pub(crate) identities: bool,
}

impl<S> tl_pack::Scoped for QueryAccess<S> {
    fn store(&self) -> &StoreId {
        self.store.store()
    }
}

impl<S: tl_storage::ObjectStore + Clone + 'static> tl_pack::ArtifactReader for QueryAccess<S> {
    type Stream = futures::stream::BoxStream<'static, Result<arrow_array::RecordBatch>>;
    fn scan(&self, request: tl_work::Scan<'_>) -> Self::Stream {
        self.scan_pruned(request, None)
    }
    /// SQL pushdown prunes only ordinary authorized tables. Remote, catalog
    /// and inspected reads ignore it; the query still filters rows.
    fn scan_pruned(&self, request: tl_work::Scan<'_>, prune: Option<&tl_work::Prune>) -> Self::Stream {
        if !self.roots.contains(request.root) {
            if let Some(remote) = &self.remote {
                return self.read_remote(remote, request);
            }
            return Box::pin(futures::stream::once(async {
                Err(Error::PermissionDenied("input outside query assignment".into()))
            }));
        }
        // The store checks the typed projection and revocation fence on read.
        if let Some(budget) = &self.inspection {
            let stream = tl_table::tables(&self.store).inspect_scan(request, budget.clone());
            let Some(grant) = self.media.clone() else {
                return stream;
            };
            let manifest = &self._snapshot.base.manifest;
            let version = (manifest.branch.clone(), manifest.id.clone());
            let store = self.store.clone();
            use futures::TryStreamExt;
            return Box::pin(stream.and_then(move |batch| {
                std::future::ready(grant.observe(&store, &version, &batch).map(|()| batch))
            }));
        }
        if let Some(name) = request.root.strip_prefix("catalog/") {
            return self.metadata(name.to_owned(), request.projection.to_vec());
        }
        tl_table::tables(&self.store).scan_window(request, self.window.clone(), prune.cloned())
    }
}

impl<S> QueryAccess<S> {
    /// Reads of `snapshot` limited to the `selected` outputs.
    pub fn open(
        mut store: Owner<S>,
        snapshot: Arc<ReadSnapshot>,
        selected: &Set<(NodeId, String)>,
    ) -> Result<Self> {
        let nodes = selected.iter().map(|(node, _)| node.clone()).collect();
        if !Arc::ptr_eq(store.readers(), OwnedRwLockReadGuard::rwlock(&snapshot._protection)) {
            return Err(Error::PlanStale);
        }
        let (mut tables, mut unmaterialized) = if selected.is_empty() {
            store.check_grants()?;
            (Map::new(), Map::new())
        } else {
            history(&store).read_tables_inner(&snapshot, &nodes)?
        };
        tables.retain(|key, _| selected.contains(key));
        unmaterialized.retain(|key, _| selected.contains(key));
        let roots = tables.values().map(|table| table.root.content.clone()).collect();
        // The query's scans read each physical extent once (payload::flight).
        store.scope_flights();
        Ok(Self {
            store,
            _snapshot: snapshot,
            tables,
            unmaterialized,
            roots,
            inspection: None,
            window: None,
            media: None,
            remote: None,
            operations: Arc::default(),
            workers: Arc::default(),
            identities: true,
        })
    }
}

pub trait SignedReads {
    fn signed(&self) -> Result<tl_table::IssuedGrants>;
}
