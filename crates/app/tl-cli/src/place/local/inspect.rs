//! Tables of one version for an editor.
use arrow_array::{Array, cast::AsArray};
use arrow_json::{WriterBuilder, writer::JsonArray};
use futures_util::TryStreamExt;
use tl_api::{HistoryEntry, Inspection, Parameters, Query, SnapshotTables};
use tl_core::{Error, Result, runtime};

use super::Local;
use crate::place::{INSPECTED_BYTES, INSPECTED_ROWS, Inspected, too_large};

/// Tables of one page of names.
const TABLES: usize = 1000;

/// The name of the type of a column, as a server says it to its clients.
fn kind(column: &dyn Array) -> String {
    let name = if column.as_fixed_size_binary_opt().is_some_and(|bytes| bytes.value_length() == 52) {
        // A row has the address of a stored file, as text, and not what is in the file.
        "File"
    } else if column.as_list_opt::<i32>().is_some() || column.as_fixed_size_list_opt().is_some() {
        "List"
    } else if column.as_struct_opt().is_some() {
        "Struct"
    } else if column.as_binary_opt::<i32>().is_some() || column.as_binary_view_opt().is_some() {
        "Bytes"
    } else if column.as_string_view_opt().is_some() {
        "Utf8"
    } else {
        return column.data_type().to_string();
    };
    name.into()
}

impl Local {
    async fn version(&self, commit: &str) -> Result<HistoryEntry> {
        let entry = self.engine().log(&self.caller, commit, 1).await?.pop();
        entry.ok_or_else(|| Error::NotFound(format!("no version {commit}")))
    }

    pub(super) async fn tables(&self, commit: &str, after: Option<String>) -> Result<SnapshotTables> {
        let version = self.version(commit).await?;
        let tables = self.engine().tables(&self.caller, commit).await?;
        let mut rest = tables.into_keys().filter(|name| after.as_ref().is_none_or(|after| name > after));
        let names: Vec<_> = rest.by_ref().take(TABLES).collect();
        let next = rest.next().and_then(|_| names.last().cloned());
        Ok(SnapshotTables { run_id: version.run_id, names, next })
    }

    pub(super) async fn inspect(&self, statement: String, read: Inspection) -> Result<Inspected> {
        let query = Query { statement, parameters: Parameters::default() };
        let (snapshot, mut batches) = self.engine().inspect(&self.caller, &self.at(), &query, &read).await?;
        let mut writer = WriterBuilder::new().with_explicit_nulls(true).build::<_, JsonArray>(Vec::new());
        let (mut columns, mut rows) = (Vec::new(), 0);
        while let Some(batch) = batches.try_next().await? {
            if columns.is_empty() {
                let schema = batch.schema();
                let named = schema.fields().iter().zip(batch.columns());
                columns = named.map(|(field, column)| (field.name().clone(), kind(column))).collect();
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

#[test]
fn types_have_the_names_that_a_server_gives_them() {
    use arrow_array::{
        BinaryViewArray, FixedSizeBinaryArray, Int64Array, ListArray, RecordBatch, StringViewArray,
        StructArray, types::Int64Type,
    };
    let bytes = |width: usize| FixedSizeBinaryArray::try_from_iter([vec![0; width]].into_iter()).unwrap();
    let numbers = Int64Array::from(vec![1]);
    let row = RecordBatch::try_from_iter([("x", std::sync::Arc::new(numbers.clone()) as _)]).unwrap();
    let columns: [(&dyn Array, &str); 7] = [
        (&bytes(52), "File"),
        (&bytes(16), "FixedSizeBinary(16)"),
        (&ListArray::from_iter_primitive::<Int64Type, _, _>([Some([Some(1)])]), "List"),
        (&StructArray::from(row), "Struct"),
        (&BinaryViewArray::from_iter_values([b"x"]), "Bytes"),
        (&StringViewArray::from_iter_values(["x"]), "Utf8"),
        (&numbers, "Int64"),
    ];
    for (column, name) in columns {
        assert_eq!(kind(column), name);
    }
}
