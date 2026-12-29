//! Copy the rows that a query selects.
use futures_util::TryStreamExt;
use tl_api::Query;
use tl_core::{Error, Result, digest, invalid};
use tl_graph::{LineageId, Schema};
use tl_run::CommitId;
use tl_sql::PreparedQuery;
use tl_tables::{BlobRefs, CommitOutcome, HeadRef, Tables, decode_cbor};
use tl_types::{Commit, ReadSet, TableRoot, TargetKey};

use crate::engine::{LocalEngine, now_ms};
use crate::plan::{SCOPE, writable};
use crate::refs::Side;
use crate::rows::TableWriter;
use crate::sql::VIEWS;

impl LocalEngine {
    /// Store the result of a query over `source` as a commit of `sink`.
    pub(super) async fn slice(
        &self,
        sql: &str,
        (id, source): (CommitId, Commit),
        sink: &Side<'_>,
        branch: &str,
    ) -> Result<CommitId> {
        let query = Query { statement: sql.to_owned(), parameters: Default::default() };
        let query = PreparedQuery::parse(&query)?;
        let name = query.tables().map(|(_, name)| name).find(|name| source.names.contains_key(*name));
        let name = name.map(str::to_owned);
        let name = name.ok_or_else(|| invalid("a slice has to read a table of the branch"))?;
        let known = source.names[&name].clone();
        let places = self.blob_columns(&query, &source).await?;
        let (fields, mut rows) = self.rows_of(query, (id.clone(), source.clone())).await?;
        // The slice of a source stays a source. Anything else is a table that no operation computes.
        let same = |schema: &Schema| schema == &fields;
        let target = match source.schemas.get(&known).filter(|schema| same(schema)) {
            Some(_) => known,
            None => TargetKey { node: LineageId(digest("slice-v1", [sql, &id])), port: None },
        };
        let computed = self.meta(&source).await?.computed.contains(&target.node);
        let mut writer = TableWriter::new(&sink.tables, SCOPE, &fields, &target.node.0);
        let blobs: Vec<_> = (0..fields.len()).filter(|&i| fields[i].ty.contains_blob()).collect();
        let (tables, mut copied) = (self.tables_of(&source), BlobRefs::new());
        while let Some(page) = rows.try_next().await? {
            for column in blobs.iter().map(|&i| page.column(i)) {
                let mut found = BlobRefs::new();
                for (table, place) in &places {
                    found.extend(tables.find_blobs(table, *place, column).await?);
                }
                found.retain(|key, _| !copied.contains_key(key));
                let new = tables.copy_blobs(&sink.tables, SCOPE, found).await?;
                writer.locate(&new);
                copied.extend(new);
            }
            writer.push(page).await?;
        }
        let root = writer.finish().await?.root;
        self.place(sink, branch, (name, target, fields, root), computed).await
    }

    /// Every stored column with blobs that a query can take them from.
    async fn blob_columns(&self, query: &PreparedQuery, source: &Commit) -> Result<Vec<(TableRoot, usize)>> {
        let views = self.views(source).await?;
        let columns = query.tables().filter_map(|(_, name)| views.get(name)).flat_map(|view| &view.columns);
        let blobs = columns.filter(|(field, ..)| field.ty.contains_blob());
        Ok(blobs.filter_map(|(_, target, i)| Some((source.tables.get(target)?.clone(), *i))).collect())
    }

    /// Add a table to a branch of `sink`.
    async fn place(
        &self,
        sink: &Side<'_>,
        branch: &str,
        (name, target, schema, root): (String, TargetKey, Schema, TableRoot),
        computed: bool,
    ) -> Result<CommitId> {
        let (head, state) = sink.tables.resolve_head(branch).await?;
        let base = match &head {
            Some(id) => {
                let known = sink.tables.read_commit(0, id).await?;
                known.ok_or_else(|| Error::VersionGone(format!("commit {id}")))?
            }
            None => Commit::default(),
        };
        writable(branch, &base)?;
        let rules = state.body.as_ref().map(|body| decode_cbor::<HeadRef>(body)).transpose()?;
        if rules.is_some_and(|rules| rules.protected) {
            let refused = format!("branch {branch} is protected and takes no selected rows");
            return Err(Error::PermissionDenied(refused));
        }
        // What an operation computed stays so, and what nobody computed can be edited.
        let known = sink.tables.commit_meta(&base).await?;
        let mut meta = known.as_deref().cloned().unwrap_or_default();
        if computed {
            meta.computed.insert(target.node.clone());
        } else {
            meta.computed.remove(&target.node);
        }
        let mut commit = Commit { parent: head.clone(), compacted_from: None, created_ms: now_ms(), ..base };
        commit.sys_tables.retain(|table, _| table == VIEWS);
        commit.names.insert(name, target.clone());
        commit.schemas.insert(target.clone(), schema);
        commit.tables.insert(target, root);
        if known.as_deref() != Some(&meta) {
            commit.meta_extent = Some(sink.tables.write_meta(SCOPE, meta, Vec::new()).await?.1);
        }
        let read_set = ReadSet { branch: branch.to_owned(), expected_head: head, ..ReadSet::default() };
        match sink.tables.commit_cas(branch, state.token.as_ref(), &read_set, &commit).await? {
            CommitOutcome::Published(id) => Ok(id),
            CommitOutcome::Conflict { .. } => Err(Error::PlanStale),
        }
    }
}
