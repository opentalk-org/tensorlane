//! Bind each selected predicate only to its archived inputs. Read authority
//! ends with the parent lease even when a query stream is retained.
use crate::assignment::refresh::*;
use tl_core::Set;
use tl_graph::PortRef;

pub(super) struct Inputs {
    snapshot: Arc<tl_history::ReadSnapshot>,
    ports: Map<String, Map<String, PortRef>>,
}

impl StartingView {
    pub(crate) fn authorize<S>(
        &mut self,
        store: &Owner<S>,
        run: &str,
        predicates: &crate::assignment::Predicates,
    ) -> Result<()> {
        self.alias.clone_from(&predicates.alias);
        if predicates.inputs.is_empty() {
            return Ok(());
        }
        let mut ports: Map<String, Map<String, PortRef>> = Map::new();
        for (port, predicate) in self.actions.iter().filter_map(SliceAction::predicate) {
            if let Some(tables) = predicates.inputs.get(predicate) {
                ports.entry(port.into()).or_default().extend(tables.clone());
            }
        }
        if !ports.is_empty() {
            let snapshot = tl_history::history(store).read_seed(run)?;
            self.inputs = Some(Inputs { snapshot: Arc::new(snapshot), ports });
        }
        Ok(())
    }
}

pub(super) struct Bound<S> {
    pub access: tl_history::QueryAccess<S>,
    pub sources: Map<String, tl_work::ReadBinding>,
    pub allowed: Map<String, Set<usize>>,
}

impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    pub(super) fn bind_query(&self, view: &StartingView, port: &str) -> Result<Option<Bound<S>>> {
        let Some(inputs) = &view.inputs else { return Ok(None) };
        let Some(tables) = inputs.ports.get(port) else { return Ok(None) };
        let key = |r: &tl_graph::InputRef| (r.node.clone(), r.port.clone().unwrap_or_default());
        let selected = tables
            .values()
            .flat_map(|t| std::iter::once(&t.row).chain(t.columns.values()))
            .map(key)
            .collect();
        let access = tl_history::QueryAccess::open(self.store.clone(), inputs.snapshot.clone(), &selected)?;
        let available = access.tables();
        let mut sources = Map::new();
        let mut allowed: Map<String, Set<usize>> = Map::new();
        for (name, table) in tables {
            let row = available.get(&key(&table.row)).ok_or(Error::PlanStale)?;
            let n = row.schema.len();
            allowed.entry(row.root.content.clone()).or_default().extend(n..n + tl_graph::ROW_COLUMNS.len());
            for r in table.columns.values() {
                let root = &available.get(&key(r)).ok_or(Error::PlanStale)?.root.content;
                allowed.entry(root.clone()).or_default().insert(r.column.ok_or(Error::PlanStale)?);
            }
            sources.insert(name.clone(), row.binding(table.clone(), available)?);
        }
        Ok(Some(Bound { access, sources, allowed }))
    }

    pub(super) fn query(&self, view: &StartingView, port: &str) -> Result<Option<tl_pack::QueryInputs>> {
        let Some(Bound { access, sources, allowed }) = self.bind_query(view, port)? else { return Ok(None) };
        let state = self.state.clone();
        let authorized = self.write.authorized.clone();
        let read = Arc::new(move |scan: Scan<'_>| {
            if !allowed
                .get(scan.root)
                .is_some_and(|columns| scan.projection.iter().all(|i| columns.contains(i)))
            {
                return stream::once(async {
                    Err(Error::PermissionDenied("input outside predicate assignment".into()))
                })
                .boxed();
            }
            Self::guarded(access.scan(scan), state.clone(), authorized.clone())
        });
        Ok(Some(tl_pack::QueryInputs { sources, read }))
    }
}
