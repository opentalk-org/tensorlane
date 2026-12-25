//! Only assignment metadata crosses the client connection. The embedded worker
//! reads immutable ranges and stages the verified closure under a reader fence.
mod actors;
use super::{
    Arc, ArtifactReader, AssignedQuery, Caller, Error, Map, PreparedQuery, Project, Query, QueryAccess,
    Result, Store, invalid, runtime,
};
use actors::StateRequest;
use tl_pack::{QueryGrants, ReadGrant};
use tl_store::{Editable, IssuedGrants};

/// Issues one SQL assignment per pulled slice, on demand.
type Assignments<'a> = Box<
    dyn FnMut() -> std::pin::Pin<Box<dyn Future<Output = Result<AssignedQuery>> + Send + 'a>> + Send + 'a,
>;

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub(super) fn validated(
        job: AssignedQuery,
        origin: &tl_run::Origin,
        table: &str,
        slice: Option<&str>,
    ) -> Result<(PreparedQuery, Vec<super::CatalogView>, QueryGrants)> {
        let parsed = Self::check_assignment(&job, origin, table, slice)?;
        let (_, views, grants) = job.request;
        Ok((parsed, views, grants.reads))
    }

    /// Accept only the exact export statement over one view of the origin.
    pub(super) fn check_assignment(
        job: &AssignedQuery,
        origin: &tl_run::Origin,
        table: &str,
        slice: Option<&str>,
    ) -> Result<PreparedQuery> {
        let (query, views, _) = &job.request;
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(runtime)?;
        let expected = Project::<S>::pull_query(table, slice);
        let parsed = PreparedQuery::parse(&expected)?;
        if job.id.is_empty()
            || job.expires_at_s <= now.as_secs()
            || query.statement != expected.statement
            || !query.parameters.named.is_empty()
            || !query.parameters.positional.is_empty()
            || parsed.needs_writers()
            || parsed.tables().ne([(None, table)])
            || views.len() != 1
            || views[0].store != origin.store
            || views[0].commit != origin.commit
            || views[0].alias.is_some()
            || views[0].tables.len() != 1
            || !views[0].tables.contains_key(table)
        {
            return Err(Error::PlanStale);
        }
        Ok(parsed)
    }

    pub fn pull_query(table: &str, slice: Option<&str>) -> Query {
        let statement = slice
            .map(str::to_owned)
            .unwrap_or_else(|| format!("SELECT *, _pos, _id FROM \"{}\"", table.replace('"', "\"\"")));
        Query { statement, parameters: Default::default() }
    }
}

impl<S> Project<S>
where
    Store<S>: Editable + ArtifactReader + Clone + Send + 'static,
    QueryAccess<S>: ArtifactReader + Send + Sync + 'static,
{
    pub fn pull_grants(
        &self,
        caller: &Caller,
        grants: &IssuedGrants,
        hashes: &[String],
    ) -> Result<Vec<Option<ReadGrant>>> {
        self.authorize(caller)?;
        self.store.blob_grants(grants, hashes)
    }

    /// The next grants of an exported table too large for one message.
    pub async fn pull_page(
        &self,
        caller: &Caller,
        grants: &IssuedGrants,
        root: tl_core::Hash,
        start: u64,
    ) -> Result<QueryGrants> {
        self.authorize(caller)?;
        let pager = grants.reads.pager().ok_or(Error::PlanStale)?;
        pager(root, start).await
    }

    pub async fn pull<'a>(
        &self,
        caller: &Caller,
        request: tl_api::Pull,
        mut assignment: Assignments<'a>,
        mut request_blobs: Box<tl_store::BlobRequest<'a>>,
        mut request_states: Box<StateRequest<'a>>,
    ) -> Result<String> {
        self.authorize(caller)?;
        let _active = self.reserve().await?;
        let tl_api::Pull { name, commit, slice, tables } = request;
        let hold = Arc::new(self.store.history().read_branch("main")?);
        let origin = self.store.history().tracked(&name)?;
        if tables.is_empty() || tables.len() > 256 || origin.commit != commit {
            return Err(Error::PlanStale);
        }
        let binding = if let Some((remote, _)) = name.split_once('/')
            && tl_run::override_store(remote)
        {
            let repo = tl_repo::GitRepository::open(&self.repository)?;
            if repo.bare() || self.store.replication_status()? {
                return Err(invalid("local dependency stores require a local destination"));
            }
            let dir = repo
                .override_stores()?
                .into_values()
                .find(|store| store.name == remote)
                .ok_or(Error::PlanStale)?
                .directory()?;
            (self.store.history().tracked_zone(&origin)?.as_deref() == Some("disk")).then_some(dir)
        } else {
            None
        };
        if let Some(directory) = binding.clone() {
            let mut fetch = request_blobs;
            let id = origin.store.clone();
            request_blobs = Box::new(move |hashes| {
                let result = fetch(hashes);
                let (root, store) = (directory.clone(), id.clone());
                Box::pin(async move {
                    let mut grants = result.await?;
                    for grant in grants.iter_mut().flatten() {
                        grant.bind_override(&root, &store)?;
                    }
                    Ok(grants)
                })
            });
        }
        let node = self.sql.as_ref().ok_or_else(|| invalid("missing embedded query node"))?;
        let (names, generated, stateful) = if slice.is_none() {
            let mut generated = self.store.history().generated_inputs(&origin)?;
            let archives = self.archives();
            let (source, wanted) = (origin.clone(), tables.clone());
            tokio::task::spawn_blocking(move || {
                let mirror = archives.mirror(&source)?;
                let compiled = super::preview::archived(&mirror, source.git)?.current;
                generated.retain(|id, (_, hash)| {
                    compiled.graph.nodes.get(id).is_some_and(|op| {
                        use tl_graph::{ComputeShape, OpKind};
                        op.op_hash == *hash
                            && op.inputs.is_empty()
                            && op.actors.is_empty()
                            && op.secret_names().is_empty()
                            && matches!(
                                op.kind,
                                OpKind::Compute { shape: ComputeShape::Source | ComputeShape::Once, .. }
                            )
                    })
                });
                let stateful = wanted.into_iter().filter(|table| actors::stateful(&compiled, table));
                let stateful = stateful.collect::<tl_core::Set<_>>();
                Ok::<_, Error>((compiled.names, generated, stateful))
            })
            .await
            .map_err(runtime)??
        } else {
            Default::default()
        };
        let dependency =
            slice.is_none() && (!generated.is_empty() || self.store.history().clean_origin(&origin)?);
        let (mut roots, mut schemas) = (Map::new(), Map::new());
        let mut sources = Map::new();
        let mut states = Map::new();
        for table in tables {
            if roots.contains_key(&table) || table.is_empty() {
                return Err(invalid("expected distinct offline tables"));
            }
            let job = assignment().await?;
            let (parsed, views, mut grants) = Self::validated(job, &origin, &table, slice.as_deref())?;
            if let Some(dir) = &binding {
                grants.bind_override(dir, &origin.store)?;
            }
            let access = self
                .store
                .clone()
                .query_access(hold.clone(), &Default::default())?
                .download(grants, &name, &table)?;
            // SQL output does not carry the primary key markers. Rebuild the
            // key index while staging, only for the exact archived declaration.
            let expected = views[0].tables[&table].0.clone();
            let (mut schema, batches) = if slice.is_some() {
                let batches = node(parsed, views, access)?;
                (tl_sql::logical_schema(batches.schema())?, batches)
            } else {
                tl_sql::export(&views[0], &table, move |scan| access.scan(scan))?
            };
            if let Some(t) = names.tables.get(&table).filter(|t| {
                slice.is_none()
                    && t.schema.len() + 2 == schema.len()
                    && t.schema.iter().enumerate().all(|(i, f)| t.columns.get(&f.name) == Some(&t.row.at(i)))
            }) {
                for (field, declared) in schema.iter_mut().zip(&t.schema) {
                    if field.name != declared.name || field.ty != declared.ty {
                        return Err(Error::PlanStale);
                    }
                    field.key = declared.key;
                }
                if names.editable.contains(&table)
                    || t.row.port.is_none()
                        && generated.get(&t.row.node).is_some_and(|(root, _)| *root == expected)
                {
                    sources.insert(table.clone(), (t.row.node.clone(), t.schema.clone(), expected));
                }
            }
            schemas.insert(table.clone(), schema.clone());
            let namespace = tl_core::digest("offline-table-v1", [&name, &commit, &table]);
            let root = self
                .store
                .materialize(
                    namespace,
                    dependency.then(|| (origin.clone(), table.clone())),
                    schema,
                    batches,
                    &mut *request_blobs,
                )
                .await?;
            if stateful.contains(&table) {
                let granted = request_states().await?;
                let binding = binding.as_deref().map(|directory| (directory, &origin.store));
                states.append(&mut self.receive_states(granted, binding).await?);
            }
            request_blobs(Vec::new()).await?;
            roots.insert(table, root);
        }
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            if slice.is_none() {
                store.history().publish_states(&name, &commit, &roots, &states)?;
            }
            store.history().publish_pull(&name, &commit, slice, roots, schemas, sources)
        })
        .await
        .map_err(runtime)?
    }
}
