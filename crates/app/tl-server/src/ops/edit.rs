//! Edits of the rows of a source.
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use bytes::Bytes;
use serde_json::Value;
use tl_api::{EditAction, EditRequest, Permission, Reply, Source};
use tl_columns::{decode_json_batch, decode_literal};
use tl_core::{Map, Result, invalid, runtime};
use tl_engine::{EditOp, EditSource, with_files};
use tl_graph::Schema;
use tl_run::{Caller, Scope};

use super::Task;
use crate::http::{Answer, complete};

/// Rows that are decoded together.
const PAGE: usize = 1024;

/// The types that Arrow has for a declared schema. Only a column that says so can name a stored file.
fn arrow(schema: &Schema) -> Result<SchemaRef> {
    let types = decode_literal(schema, &[])?.schema();
    let tagged = types.fields().iter().zip(schema).map(|(field, declared)| {
        let mut field = Field::clone(field);
        if declared.ty.contains_blob() {
            let ty = serde_json::to_string(&declared.ty).map_err(runtime)?;
            field.metadata_mut().insert("tensorlane.type".into(), ty);
        }
        Ok(field)
    });
    Ok(Arc::new(ArrowSchema::new(tagged.collect::<Result<Vec<_>>>()?)))
}

/// The only column that names a row, as edits by key need it.
fn key(schema: &Schema) -> Result<String> {
    let mut keys = schema.iter().filter(|field| field.key);
    match (keys.next(), keys.next()) {
        (Some(key), None) => Ok(key.name.clone()),
        _ => Err(invalid("the table needs exactly one key column for this edit")),
    }
}

/// Pages of whole lines.
fn pages(rows: &[u8]) -> Vec<&[u8]> {
    let (mut pages, mut start, mut count) = (Vec::new(), 0, 0);
    for (end, _) in rows.iter().enumerate().filter(|(_, byte)| **byte == b'\n') {
        count += 1;
        if count == PAGE {
            pages.push(&rows[start..=end]);
            (start, count) = (end + 1, 0);
        }
    }
    if start < rows.len() {
        pages.push(&rows[start..]);
    }
    pages
}

/// The key of each row, as text.
fn keys(rows: &[u8], column: &str) -> Result<Vec<String>> {
    let lines = rows.split(|byte| *byte == b'\n').filter(|line| !line.trim_ascii().is_empty());
    let key = |(at, line): (usize, &[u8])| {
        let bad = || invalid(format!("row {} has no {column}, or something else", at + 1));
        let mut row: Map<String, Value> = serde_json::from_slice(line).map_err(|_| bad())?;
        match (row.remove(column), row.is_empty()) {
            (Some(Value::String(text)), true) => Ok(text),
            (Some(value @ (Value::Number(_) | Value::Bool(_))), true) => Ok(value.to_string()),
            _ => Err(bad()),
        }
    };
    lines.enumerate().map(key).collect()
}

/// Decode rows page by page. The engine checks the files that they name.
fn decoded(types: &SchemaRef, rows: &[u8]) -> Result<Vec<RecordBatch>> {
    let page = |page| {
        let (batch, files) = decode_json_batch(types.clone(), page)?;
        if files.is_empty() { Ok(vec![batch]) } else { with_files(&batch, &files) }
    };
    Ok(pages(rows).into_iter().map(page).collect::<Result<Vec<_>>>()?.concat())
}

/// The same types and before them the ID of the row.
fn with_id(types: &SchemaRef) -> SchemaRef {
    let id = Arc::new(Field::new("_id", DataType::UInt64, false));
    let fields: Vec<_> = std::iter::once(id).chain(types.fields().iter().cloned()).collect();
    Arc::new(ArrowSchema::new_with_metadata(fields, types.metadata().clone()))
}

/// Take the IDs out of rows that `with_id` decoded.
fn split_ids(mut batch: RecordBatch) -> Result<(Vec<u64>, RecordBatch)> {
    let ids = batch.remove_column(0);
    let ids = ids.as_any().downcast_ref::<UInt64Array>().ok_or_else(|| runtime("row IDs of another type"))?;
    Ok((ids.values().to_vec(), batch))
}

/// What an edit does, and how many rows it names.
fn decode(schema: &Schema, action: EditAction, rows: &[u8]) -> Result<(Vec<EditOp>, u64)> {
    let count = |batches: &[RecordBatch]| batches.iter().map(|batch| batch.num_rows() as u64).sum();
    match action {
        EditAction::Append => {
            let batches = decoded(&arrow(schema)?, rows)?;
            let count = count(&batches);
            Ok((batches.into_iter().map(EditOp::Append).collect(), count))
        }
        EditAction::Upsert => {
            let (key_col, batches) = (key(schema)?, decoded(&arrow(schema)?, rows)?);
            let count = count(&batches);
            let upsert = |batch| EditOp::Upsert { key_col: key_col.clone(), batch };
            Ok((batches.into_iter().map(upsert).collect(), count))
        }
        EditAction::Delete => {
            let key_col = key(schema)?;
            let keys = keys(rows, &key_col)?;
            let count = keys.len() as u64;
            Ok((vec![EditOp::DeleteKeys { key_col, keys }], count))
        }
        EditAction::UpsertId => {
            let batches = decoded(&with_id(&arrow(schema)?), rows)?;
            let count = count(&batches);
            let upsert = |batch| split_ids(batch).map(|(rows, batch)| EditOp::UpsertId { rows, batch });
            Ok((batches.into_iter().map(upsert).collect::<Result<_>>()?, count))
        }
        EditAction::DeleteId => {
            let batches = decoded(&with_id(&Arc::new(ArrowSchema::empty())), rows)?;
            let count = count(&batches);
            let ids = batches.into_iter().map(|batch| Ok(split_ids(batch)?.0));
            Ok((vec![EditOp::DeleteId { rows: ids.collect::<Result<Vec<_>>>()?.concat() }], count))
        }
    }
}

impl Task {
    pub(super) async fn edit(
        &self,
        caller: Caller,
        edit: EditRequest<Source>,
        rows: Bytes,
    ) -> Result<Answer> {
        let project = self.entry.project.clone();
        let branch = edit.branch.or(edit.local_branch).unwrap_or_else(|| project.branch.clone());
        caller.scope.branch(&branch)?;
        self.check_source(&caller, &edit.source).await?;
        let frozen = project.sources.freeze(&branch, &edit.source, &Map::new()).await?;
        let source = EditSource::find(&frozen.compilation.names, &format!("{}:{}", edit.path, edit.name))?;
        let (schema, action) = (source.schema.clone(), edit.action);
        // Many rows take a while, and other requests need this thread.
        let decoding = tokio::task::spawn_blocking(move || decode(&schema, action, &rows));
        let (ops, count) = decoding.await.map_err(runtime)??;
        // The engine checks the edit against these, whatever else the token may read.
        let editable = self.entry.access.allow.get(&Permission::Edit).cloned();
        let scope = Scope {
            tables: editable.unwrap_or_else(|| Some(Default::default())),
            ..Scope::clone(&caller.scope)
        };
        let caller = Caller { scope: scope.into(), ..caller };
        // With a key the engine makes it once, on whatever replica it arrives.
        let work = async move { project.engine.edit(&caller, &branch, &source, &ops).await };
        Answer::one(Reply::Edited { commit_id: complete(self.admitted(work)).await?, rows: count })
    }
}

#[cfg(test)]
mod tests {
    use tl_graph::TypeSpec;

    use super::*;

    fn schema() -> Schema {
        vec![
            tl_graph::Field { key: true, ..tl_graph::Field::new("id", TypeSpec::Int) },
            tl_graph::Field::new("name", TypeSpec::Nullable(Box::new(TypeSpec::Str))),
        ]
    }

    #[test]
    fn rows_become_operations() {
        let rows = b"{\"id\":1,\"name\":\"a\"}\n{\"id\":\"9007199254740993\",\"name\":null}\n";
        let (ops, count) = decode(&schema(), EditAction::Upsert, rows).unwrap();
        assert!(
            matches!(&ops[..], [EditOp::Upsert { key_col, batch }] if key_col == "id" && batch.num_rows() == 2)
        );
        assert_eq!(count, 2);
        let (ops, count) = decode(&schema(), EditAction::Delete, b"{\"id\":1}\n\n{\"id\":\"2\"}").unwrap();
        assert!(matches!(&ops[..], [EditOp::DeleteKeys { keys, .. }] if keys == &["1", "2"]));
        assert_eq!(count, 2);
        for (action, bad) in [
            (EditAction::Delete, "{\"name\":\"a\"}"),
            (EditAction::Delete, "{\"id\":1,\"name\":\"a\"}"),
            (EditAction::Append, "{\"id\":1}"),
            (EditAction::Append, "{\"id\":\"x\",\"name\":null}"),
            (EditAction::UpsertId, "{\"id\":1,\"name\":null}"),
            (EditAction::DeleteId, "{\"_id\":1,\"id\":1}"),
            (EditAction::DeleteId, "{\"_id\":-1}"),
        ] {
            assert!(decode(&schema(), action, bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn rows_are_named_by_their_id() {
        let most = u64::MAX;
        let rows =
            format!("{{\"_id\":\"{most}\",\"id\":1,\"name\":\"a\"}}\n{{\"name\":null,\"id\":2,\"_id\":7}}\n");
        let (ops, count) = decode(&schema(), EditAction::UpsertId, rows.as_bytes()).unwrap();
        let [EditOp::UpsertId { rows, batch }] = &ops[..] else { panic!("{ops:?}") };
        assert_eq!((&rows[..], batch.schema(), count), (&[most, 7][..], arrow(&schema()).unwrap(), 2));
        let (ops, count) = decode(&schema(), EditAction::DeleteId, b"{\"_id\":3}\n{\"_id\":4}").unwrap();
        assert!(matches!(&ops[..], [EditOp::DeleteId { rows }] if rows == &[3, 4]));
        assert_eq!(count, 2);
    }

    #[test]
    fn a_row_names_a_stored_file() {
        let blob = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
        let schema = vec![tl_graph::Field::new("sound", blob)];
        let file = [3; 52];
        let rows = format!("{{\"sound\":null}}\n{{\"sound\":{{\"file\":\"{}\"}}}}\n", "03".repeat(52));
        let (ops, count) = decode(&schema, EditAction::Append, rows.as_bytes()).unwrap();
        let [EditOp::Append(inline), EditOp::Append(stored)] = &ops[..] else { panic!("{ops:?}") };
        assert_eq!((inline.num_rows(), stored.num_rows(), count), (1, 1, 2));
        let stored = stored.column(0).as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().unwrap();
        assert_eq!(stored.value(0), file);
    }

    #[test]
    fn many_rows_come_in_pages() {
        let rows = "{\"id\":1,\"name\":null}\n".repeat(PAGE * 2 + 1);
        assert_eq!(pages(rows.as_bytes()).len(), 3);
        assert_eq!(pages(rows.as_bytes()).concat(), rows.as_bytes());
        assert_eq!(pages(b"").len(), 0);
    }
}
