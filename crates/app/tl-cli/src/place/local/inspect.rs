//! Tables of one version for an editor. The engine answers SQL and names tables. The source of the version says
//! what made their columns.
use std::sync::{Arc, PoisonError};

use arrow_array::{cast::AsArray, types::Int64Type};
use arrow_json::{WriterBuilder, writer::JsonArray};
use futures_util::TryStreamExt;
use tl_api::{ColumnInfo, HistoryEntry, Inspection, Parameters, Query, Snapshot, SnapshotTables, TableInfo};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_graph::Compilation;
use tl_run::{GitRevision, Preview};
use tl_sql::PreparedQuery;
use tl_types::TargetKey;

use super::Local;
use crate::{
    place::{INSPECTED_BYTES, INSPECTED_ROWS, Inspected, Place, too_large},
    source::{Frozen, blocking},
};

/// Tables of one page of names.
const TABLES: usize = 1000;

impl Local {
    async fn version(&self, commit: &str) -> Result<HistoryEntry> {
        let entry = self.opened.engine.log(&self.caller, commit, 1).await?.pop();
        entry.ok_or_else(|| Error::NotFound(format!("no version {commit}")))
    }

    pub(super) async fn tables(&self, commit: &str, after: Option<String>) -> Result<SnapshotTables> {
        let version = self.version(commit).await?;
        let tables = self.opened.engine.tables(&self.caller, commit).await?;
        let mut rest = tables.into_keys().filter(|name| after.as_ref().is_none_or(|after| name > after));
        let names: Vec<_> = rest.by_ref().take(TABLES).collect();
        let next = rest.next().and_then(|_| names.last().cloned());
        Ok(SnapshotTables { run_id: version.run_id, names, next })
    }

    /// The source of a version, or `None` for one whose source this checkout does not have.
    async fn compilation(&self, sha: &str) -> Result<Option<Arc<Compilation>>> {
        if sha.is_empty() {
            return Ok(None);
        }
        let last = self.compiled.lock().unwrap_or_else(PoisonError::into_inner).clone();
        if let Some((known, compiled)) = last
            && known == sha
        {
            return Ok(Some(compiled));
        }
        let (root, revision) = (self.project.root.clone(), sha.to_owned());
        let compiled = blocking(move || {
            // Data that was pulled comes from a commit of somebody else's.
            let commit = Preview::Commit(GitRevision::parse(&revision)?);
            if tl_repo::GitRepository::open(&root)?.source_tree(&commit).is_err() {
                return Ok(None);
            }
            Ok(Some(Frozen::archived(&root, &revision)?.compilation))
        });
        let Some(compiled) = compiled.await?.map(Arc::new) else { return Ok(None) };
        *self.compiled.lock().unwrap_or_else(PoisonError::into_inner) = Some((sha.into(), compiled.clone()));
        Ok(Some(compiled))
    }

    async fn described(
        &self,
        commit: &str,
        name: &str,
        target: TargetKey,
        source: Option<&Compilation>,
    ) -> Result<TableInfo> {
        let statement = format!("SELECT count(*) AS n FROM \"{}\"", name.replace('"', "\"\""));
        let count = Query { statement, parameters: Parameters::default() };
        let batches: Vec<_> = self.sql(count, Some(commit)).await?.try_collect().await?;
        let count = batches.iter().find(|batch| batch.num_rows() == 1).map(|batch| batch.column(0));
        let count =
            count.and_then(|column| column.as_primitive_opt::<Int64Type>()).map(|column| column.value(0));
        let rows =
            count.and_then(|rows| u64::try_from(rows).ok()).ok_or_else(|| runtime("expected a count"))?;
        let port = target.port.unwrap_or_default();
        let node = target.node.0;
        let mut columns = Map::new();
        let mut operation = None;
        if let Some(Compilation { names, .. }) = source
            && let Some(table) = names.tables.get(name)
        {
            for field in table.schema.iter().filter(|field| !table.temp.contains(&field.name)) {
                let producer = table.columns.get(&field.name).map_or(&node, |column| &column.node.0).clone();
                // The engine does not say which version of a column a commit has.
                let column = ColumnInfo {
                    producer,
                    version: None,
                    key: field.key,
                    display_type: field.ty.to_string(),
                };
                columns.insert(field.name.clone(), column);
            }
            operation = names.ops.iter().find(|(_, nodes)| nodes.contains(&table.row.node));
        }
        Ok(TableInfo {
            rows,
            // The engine reads a table as a whole.
            blocks: 1,
            block: 0,
            next: 1,
            domain: format!("{node}:{port}"),
            producer: node,
            port,
            columns,
            operation: operation.map(|(name, _)| name.clone()),
        })
    }

    pub(super) async fn inspect(&self, statement: String, read: Inspection) -> Result<Inspected> {
        if read.trace {
            return Err(invalid(
                "row traces are not available on a local store: the engine does not answer them",
            ));
        }
        if read.block.is_some_and(|block| block > 0) {
            return Err(invalid("a table of a local store has one block"));
        }
        let commit = read.commit;
        if read.live && self.version(&self.at()).await?.commit != commit {
            return Err(Error::PlanStale);
        }
        let version = self.version(&commit).await?;
        let query = Query { statement, parameters: Parameters::default() };
        let mut known = self.opened.engine.tables(&self.caller, &commit).await?;
        let read = PreparedQuery::parse(&query)?;
        let source = self.compilation(&version.git_sha).await?;
        let mut tables = Map::new();
        // Of tables with a qualifier, this commit has none.
        for name in read.tables().filter_map(|(store, name)| store.is_none().then_some(name)) {
            if let Some(target) = known.remove(name) {
                let table = self.described(&commit, name, target, source.as_deref()).await?;
                tables.insert(name.to_owned(), table);
            }
        }
        let mut batches = self.sql(query, Some(&commit)).await?;
        let mut writer = WriterBuilder::new().with_explicit_nulls(true).build::<_, JsonArray>(Vec::new());
        let (mut columns, mut rows) = (Vec::new(), 0);
        while let Some(batch) = batches.try_next().await? {
            if columns.is_empty() {
                let fields = batch.schema();
                let fields = fields.fields().iter();
                columns = fields.map(|field| (field.name().clone(), field.data_type().to_string())).collect();
                if columns.iter().any(|(_, ty)| ty.contains("FixedSizeBinary")) {
                    return Err(invalid("a stored file cannot be inspected: leave its column out"));
                }
            }
            rows += batch.num_rows();
            if rows > INSPECTED_ROWS || batch.get_array_memory_size() > INSPECTED_BYTES * 4 {
                return Err(too_large());
            }
            writer.write(&batch).map_err(runtime)?;
            if writer.get_ref().len() > INSPECTED_BYTES {
                return Err(too_large());
            }
        }
        writer.finish().map_err(runtime)?;
        let rows = serde_json::from_slice(writer.get_ref()).map_err(runtime)?;
        let snapshot = Snapshot {
            commit,
            git_sha: version.git_sha,
            run_id: version.run_id,
            tables,
            lineage: None,
            traced: None,
        };
        Ok(Inspected { snapshot, columns, rows })
    }
}
