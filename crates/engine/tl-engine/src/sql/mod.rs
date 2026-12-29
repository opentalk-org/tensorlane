//! SQL over the tables of any version, and over what the store knows about itself.
mod history;
mod labels;
mod relation;
mod schema;
mod system;

use tl_api::{Permission, Query};
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_graph::{Field, NodeId, ROW_COLUMNS};
use tl_run::{Caller, CommitId};
use tl_sql::{Batches, CatalogView, InputSchema, PreparedQuery, Scan};
use tl_tables::{BatchStream, Tables};
use tl_types::{Commit, RowSource, TargetKey};

use crate::access;
use crate::engine::LocalEngine;
use crate::plan::Resolved;

pub(crate) use history::status_name;
pub use labels::RowLabels;
pub(crate) use labels::{Labelled, RowIds, Wanted, call_id, identity, lineage};
pub(crate) use relation::{Relation, StoredView, VIEWS, View, views_table};
pub(crate) use schema::{CallRow, ErrorRow, JobRow, LogRow, SystemRow, Time, schema};
pub(crate) use system::known;

const EMPTY: &str = "empty";

/// The version that a qualifier names.
#[derive(Clone, Default)]
struct Snapshot {
    /// Set at the tip of a branch, whose failed and active runs are part of it.
    branch: Option<String>,
    /// `None` for a branch that nobody has written yet.
    id: Option<CommitId>,
    commit: Commit,
    views: Map<String, View>,
}

fn unknown(name: &str, commit: &Commit) -> Error {
    let dropped = |target: &TargetKey| commit.auto_drops.iter().any(|drop| drop.node == target.node);
    if commit.names.get(name).is_some_and(dropped) {
        return Error::NotFound(format!(
            "{name} was not kept, since computing it again is cheaper. Declare it with `store`, or run it directly"
        ));
    }
    Error::NotFound(format!("no table {name} here"))
}

impl LocalEngine {
    /// Run a query of a user. Names without a qualifier belong to `branch`.
    pub(crate) async fn sql(&self, caller: &Caller, branch: &str, query: &Query) -> Result<BatchStream> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        access.branch(branch)?;
        let query = PreparedQuery::parse(query)?;
        for (qualifier, name) in query.tables() {
            if let Some(qualifier) = qualifier {
                access.branch(qualifier)?;
            }
            match schema(name) {
                Some(_) => access.reads_all()?,
                None => access.table(name)?,
            };
        }
        let (id, _) = self.stores().tables().resolve_head(branch).await?;
        let commit = match &id {
            Some(id) => self.commit(id).await?,
            None => Commit::default(),
        };
        let tip = Snapshot { branch: Some(branch.to_owned()), id, commit, views: Map::new() };
        Ok(Box::pin(self.answer(query, tip, None).await?))
    }

    /// Run a query of the engine itself over one version, which `branch` names too.
    pub(crate) async fn select(
        &self,
        branch: &str,
        id: &CommitId,
        commit: &Commit,
        sql: String,
    ) -> Result<BatchStream> {
        let query = PreparedQuery::parse(&Query { statement: sql, parameters: Default::default() })?;
        let version = Snapshot { id: Some(id.clone()), commit: commit.clone(), ..Snapshot::default() };
        Ok(Box::pin(self.answer(query, version, Some(branch)).await?))
    }

    /// Columns and rows of a query over one version, of which it can name nothing but tables.
    pub(crate) async fn rows_of(
        &self,
        query: PreparedQuery,
        (id, commit): (CommitId, Commit),
    ) -> Result<(tl_graph::Schema, Batches)> {
        let version = Snapshot { id: Some(id), commit, ..Snapshot::default() };
        let rows = self.answer(query, version, None).await?;
        Ok((tl_sql::logical_schema(rows.schema())?, rows))
    }

    async fn answer(
        &self,
        query: PreparedQuery,
        mut first: Snapshot,
        alias: Option<&str>,
    ) -> Result<Batches> {
        first.views = self.views(&first.commit).await?;
        let mut snapshots = Map::from([(None::<String>, first.clone())]);
        snapshots.extend(alias.map(|alias| (Some(alias.to_owned()), first)));
        let mut relations = Map::new();
        let mut catalogs = Map::<Option<String>, CatalogView>::new();
        for (qualifier, name) in query.tables() {
            let qualifier = qualifier.map(str::to_owned);
            if let Some(reference) = qualifier.as_ref().filter(|_| !snapshots.contains_key(&qualifier)) {
                let Resolved { id, commit, branch } = self.resolve(reference).await?;
                let views = self.views(&commit).await?;
                snapshots.insert(qualifier.clone(), Snapshot { branch, id: Some(id), commit, views });
            }
            let snapshot = &snapshots[&qualifier];
            let key = digest("sql-input-v1", [qualifier.as_deref().unwrap_or_default(), "\0", name]);
            let (relation, fields) = self.relation(snapshot, name, (&query, &key)).await?;
            relations.insert(key.clone(), relation);
            let catalog = catalogs.entry(qualifier.clone()).or_insert_with(|| CatalogView {
                store: self.config().store_id.clone(),
                commit: snapshot.id.clone().unwrap_or_else(|| EMPTY.into()),
                alias: qualifier,
                tables: Map::new(),
            });
            catalog.tables.insert(name.to_owned(), (key, fields));
        }
        let read = move |scan: Scan<'_>| match relations.get(scan.root) {
            Some(relation) => relation.read(scan.projection.to_vec()),
            None => {
                let error = invalid("a query reads a table that it did not name");
                Box::pin(futures_util::stream::iter([Err(error)])) as BatchStream
            }
        };
        let catalogs: Vec<_> = catalogs.into_values().collect();
        self.datafusion().await?.query_prepared(query, &catalogs, read)
    }

    async fn relation(
        &self,
        snapshot: &Snapshot,
        name: &str,
        (query, key): (&PreparedQuery, &Hash),
    ) -> Result<(Relation, InputSchema)> {
        if let Some(fields) = schema(name) {
            return Ok((self.system(name, snapshot).await?, fields.into()));
        }
        let Snapshot { commit, views, .. } = snapshot;
        let view = views.get(name).ok_or_else(|| unknown(name, commit))?;
        let mut fields = view.schema();
        fields.extend(ROW_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
        let mut fields = InputSchema::from(fields);
        let mut stored = StoredView::new(self.tables_of(commit), commit, view.clone())?;
        // Any other query reads nothing about the origin of rows.
        if query.needs_writers() || query.needs_identities() {
            let wanted = Wanted { writers: query.needs_writers(), parents: query.needs_parents() };
            let labels = self.labels(commit, &view.row, wanted).await?;
            fields = fields.with_provenance(key, stored.rows(), labels.provenance.clone())?;
            stored.labels = Some(labels);
        }
        Ok((Relation::Stored(stored.into()), fields))
    }

    /// Where the rows of a table of a commit come from.
    async fn labels(&self, commit: &Commit, target: &TargetKey, wanted: Wanted) -> Result<RowLabels> {
        let meta = self.meta(commit).await?;
        let root = &commit.tables[target];
        let computed = meta.computed.contains(&target.node);
        let labelled = Labelled {
            root,
            port: target.port.as_deref().unwrap_or_default(),
            // Only a source can lose rows, so only it has to say which ones it has.
            own: RowSource {
                node: target.node.clone(),
                rows: root.rows,
                index: (!computed).then(|| root.clone()),
            },
            node: meta.nodes.get(&target.node),
        };
        let name = |node: &NodeId| {
            // A name with a dot is that of a column.
            let table = |name: &str| !name.rsplit(':').next().is_some_and(|name| name.contains('.'));
            let mut names = commit.names.iter().filter(|(name, known)| known.node == *node && table(name));
            names.next().map(|(name, _)| name.clone())
        };
        labelled.labels(&self.tables_of(commit), wanted, name).await
    }
}
