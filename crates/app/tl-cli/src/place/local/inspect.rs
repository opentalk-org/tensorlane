//! Tables of one version for an editor.
use arrow_json::{WriterBuilder, writer::JsonArray};
use futures_util::TryStreamExt;
use tl_api::{HistoryEntry, Inspection, Parameters, Query, SnapshotTables};
use tl_core::{Error, Result, invalid, runtime};

use super::Local;
use crate::place::{INSPECTED_BYTES, INSPECTED_ROWS, Inspected, too_large};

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

    pub(super) async fn inspect(&self, statement: String, read: Inspection) -> Result<Inspected> {
        let query = Query { statement, parameters: Parameters::default() };
        let (snapshot, mut batches) =
            self.opened.engine.inspect(&self.caller, &self.at(), &query, &read).await?;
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
        Ok(Inspected { snapshot, columns, rows })
    }
}
