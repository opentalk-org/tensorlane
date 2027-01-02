//! SQL over the tables of any version, and over what the store knows about itself.
mod history;
mod inspect;
mod labels;
mod records;
mod relation;
mod schema;
mod system;
mod trace;

use std::ops::Range;

use arrow_array::RecordBatch;
use futures_util::{StreamExt, stream};
use tl_api::{Permission, Query};
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_graph::{Field, NodeId, ROW_COLUMNS};
use tl_run::{Caller, CommitId};
use tl_sql::{Batches, CatalogView, InputSchema, PreparedQuery, Scan};
use tl_tables::BatchStream;
use tl_types::{Commit, RowSource, TargetKey};

use crate::access;
use crate::engine::LocalEngine;
use crate::plan::{Resolved, is_commit_id};
use crate::withdraw::WITHDRAWN;

pub(crate) use history::{made, status_name, status_of};
pub use labels::RowLabels;
pub(crate) use labels::{Labelled, RowIds, Wanted, call_id, identity, lineage};
pub(crate) use records::{CostRecords, JobRecord, Work};
pub(crate) use relation::{
    Relation, StoredView, VIEWS, View, described, names_column, views_table, with_plain,
};
pub(crate) use schema::{CallRow, ErrorRow, JobRow, LogRow, SystemRow, Time, schema};
pub(crate) use system::{decode, known};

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
    /// Rows to read of the only table in the query. All, if it is not set.
    page: Option<Range<u64>>,
}

impl Snapshot {
    fn tip(&self) -> Option<(CommitId, Commit)> {
        Some((self.id.clone()?, self.commit.clone()))
    }
}

fn unknown(name: &str, commit: &Commit) -> Error {
    let dropped = |target: &TargetKey| commit.auto_drops.iter().find(|drop| drop.node == target.node);
    match commit.names.get(name).and_then(dropped) {
        Some(drop) if drop.reason == WITHDRAWN => {
            return Error::NotFound(format!(
                "the rows of {name} were withdrawn. Run it to compute them again"
            ));
        }
        Some(_) => {
            return Error::NotFound(format!(
                "{name} was not kept, since computing it again is cheaper. Declare it with `store`, or run it directly"
            ));
        }
        None => {}
    }
    Error::NotFound(format!("no table {name} here"))
}

/// The rows of a query in at least one page, so that a result without rows still tells its columns.
fn pages(rows: Batches) -> BatchStream {
    let empty = RecordBatch::new_empty(rows.schema().clone());
    Box::pin(stream::unfold((rows, Some(empty)), |(mut rows, empty)| async move {
        let page = rows.next().await.or_else(|| empty.map(Ok))?;
        Some((page, (rows, None)))
    }))
}

/// The branch and the commit of `<branch>@<commit ID>`.
fn pin(version: &str) -> Option<(&str, &str)> {
    version.rsplit_once('@').filter(|(branch, id)| !branch.is_empty() && is_commit_id(id))
}

impl LocalEngine {
    /// Run a query of a user. Names without a qualifier belong to `version`: a branch, a commit ID, or
    /// `<branch>@<commit ID>` for a commit that the name of the branch means too.
    pub(crate) async fn sql(&self, caller: &Caller, version: &str, query: &Query) -> Result<BatchStream> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let pin = pin(version);
        if pin.is_some() {
            // The commit may belong to any branch, so a pattern that matches this one does not allow it.
            if caller.scope.branches.as_ref().is_some_and(|allowed| !allowed.contains(version)) {
                return Err(Error::PermissionDenied(format!("this token does not allow version {version}")));
            }
        } else {
            access.branch(version)?;
        }
        let query = PreparedQuery::parse(query)?;
        for (qualifier, name) in query.tables() {
            if let Some(name) =
                qualifier.filter(|name| pin.is_none_or(|(branch, id)| ![branch, id].contains(name)))
            {
                access.branch(name)?;
            }
            match schema(name) {
                Some(_) => access.reads_all()?,
                None => access.table(name)?,
            };
        }
        let heads_only = access.heads_only();
        let found = match pin {
            // A caller that may read exactly this commit has named it above.
            Some((_, id)) => self.resolve(id).await,
            None => self.resolve_for(&access, version).await,
        };
        let tip = match found {
            Ok(Resolved { id, commit, branch }) => {
                Snapshot { branch, id: Some(id), commit, ..Snapshot::default() }
            }
            // A branch that nobody has written yet.
            Err(Error::NotFound(_)) if pin.is_none() && !is_commit_id(version) => {
                Snapshot { branch: Some(version.to_owned()), ..Snapshot::default() }
            }
            Err(error) => return Err(error),
        };
        let names = pin.map(|(branch, id)| [branch, id]);
        Ok(pages(self.answer(query, tip, names.as_ref().map_or(&[], |names| names), heads_only).await?))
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
        Ok(Box::pin(self.answer(query, version, &[branch], false).await?))
    }

    /// Columns and rows of a query over one version, of which it can name nothing but tables.
    pub(crate) async fn rows_of(
        &self,
        query: PreparedQuery,
        (id, commit): (CommitId, Commit),
    ) -> Result<(tl_graph::Schema, Batches)> {
        let version = Snapshot { id: Some(id), commit, ..Snapshot::default() };
        let rows = self.answer(query, version, &[], false).await?;
        Ok((tl_sql::logical_schema(rows.schema())?, rows))
    }

    /// The qualifiers `names` mean the first version. With `heads_only`, any other one means a branch and never
    /// a tag of the same name.
    async fn answer(
        &self,
        query: PreparedQuery,
        mut first: Snapshot,
        names: &[&str],
        heads_only: bool,
    ) -> Result<Batches> {
        first.views = self.views(&first.commit).await?;
        let mut snapshots = Map::from([(None::<String>, first.clone())]);
        snapshots.extend(names.iter().map(|name| (Some((*name).to_owned()), first.clone())));
        let mut relations = Map::new();
        let mut catalogs = Map::<Option<String>, CatalogView>::new();
        for (qualifier, name) in query.tables() {
            let qualifier = qualifier.map(str::to_owned);
            if let Some(reference) = qualifier.as_ref().filter(|_| !snapshots.contains_key(&qualifier)) {
                let found = match heads_only {
                    true => self.resolve_head(reference).await,
                    false => self.resolve(reference).await,
                };
                let Resolved { id, commit, branch } = found?;
                let views = self.views(&commit).await?;
                snapshots
                    .insert(qualifier.clone(), Snapshot { branch, id: Some(id), commit, views, page: None });
            }
            let missing = || tl_core::runtime("a version of the query was not read");
            let snapshot = snapshots.get(&qualifier).ok_or_else(missing)?;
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
                Box::pin(stream::iter([Err(error)])) as BatchStream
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
        let Snapshot { commit, views, page, .. } = snapshot;
        let view = views.get(name).ok_or_else(|| match commit.names.contains_key(name) {
            true => unknown(name, commit),
            // To a query, a table that never was is like a column that never was.
            false => Error::Schema(format!("no table {name} here")),
        })?;
        let mut stored = StoredView::new(self.tables_of(commit), commit, view.clone())?;
        // A blob is inline in some blocks and a descriptor in others.
        let mut inline = Map::new();
        for (i, (_, target, column)) in
            view.columns.iter().enumerate().filter(|(_, (field, ..))| field.ty.contains_blob())
        {
            let rows = stored.tables.inline_rows(&stored.roots[target].0, *column).await?;
            if rows > 0 {
                inline.insert(i, rows);
            }
        }
        let mut fields = view.schema();
        fields.extend(ROW_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
        let mut fields = InputSchema::stored(fields, stored.rows.end, &inline)?;
        if let Some(page) = page {
            stored.rows = page.clone();
        }
        // Any other query reads nothing about the origin of rows.
        if query.needs_writers() || query.needs_identities() {
            let wanted = Wanted { writers: query.needs_writers(), parents: query.needs_parents() };
            let labels = self.labels(commit, &view.row, wanted).await?;
            fields = fields.with_provenance(
                key,
                stored.rows.end - stored.rows.start,
                labels.provenance.clone(),
            )?;
            stored.labels = Some(labels);
        }
        Ok((Relation::Stored(stored.into()), fields))
    }

    /// Where the rows of a table of a commit come from.
    async fn labels(&self, commit: &Commit, target: &TargetKey, wanted: Wanted) -> Result<RowLabels> {
        let meta = self.meta(commit).await?;
        let gone = || Error::NotFound(format!("this version has no rows of {}", target.node));
        let root = commit.tables.get(target).ok_or_else(gone)?;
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
            let mut names = commit
                .names
                .iter()
                .filter(|(name, known)| known.node == *node && !names_column(commit, name));
            names.next().map(|(name, _)| name.clone())
        };
        labelled.labels(&self.tables_of(commit), wanted, name).await
    }
}
