//! Edits of the rows of a source.
use arrow_schema::SchemaRef;
use bytes::Bytes;
use serde_json::Value;
use tl_api::{EditAction, EditRequest, Permission, Reply, Source};
use tl_columns::{decode_json_batch, decode_literal};
use tl_core::{Error, Map, Result, invalid};
use tl_engine::{EditOp, EditSource};
use tl_graph::Schema;
use tl_run::{Caller, Scope};

use super::{Task, unavailable};
use crate::http::{Answer, complete};

/// Rows that are decoded together.
const PAGE: usize = 1024;

/// The types that Arrow has for a declared schema.
fn arrow(schema: &Schema) -> Result<SchemaRef> {
    Ok(decode_literal(schema, &[])?.schema())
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

/// What an edit does, and how many rows it names.
fn decode(schema: &Schema, action: EditAction, rows: &[u8]) -> Result<(Vec<EditOp>, u64)> {
    let batches = || {
        let types = arrow(schema)?;
        let page = |page: &[u8]| {
            let (batch, files) = decode_json_batch(types.clone(), page)?;
            if !files.is_empty() {
                return Err(unavailable("an edit that refers to stored files"));
            }
            Ok(batch)
        };
        let batches = pages(rows).into_iter().map(page).collect::<Result<Vec<_>>>()?;
        let count = batches.iter().map(|batch| batch.num_rows() as u64).sum();
        Ok::<_, Error>((batches, count))
    };
    match action {
        EditAction::Append => {
            let (batches, count) = batches()?;
            Ok((batches.into_iter().map(EditOp::Append).collect(), count))
        }
        EditAction::Upsert => {
            let (key_col, (batches, count)) = (key(schema)?, batches()?);
            let upsert = |batch| EditOp::Upsert { key_col: key_col.clone(), batch };
            Ok((batches.into_iter().map(upsert).collect(), count))
        }
        EditAction::Delete => {
            let key_col = key(schema)?;
            let keys = keys(rows, &key_col)?;
            let count = keys.len() as u64;
            Ok((vec![EditOp::DeleteKeys { key_col, keys }], count))
        }
        EditAction::UpsertId | EditAction::DeleteId => Err(unavailable("an edit by row ID")),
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
        let frozen = project.sources.freeze(&branch, &edit.source, &Map::new()).await?;
        let source = EditSource::find(&frozen.compilation.names, &format!("{}:{}", edit.path, edit.name))?;
        let (ops, count) = decode(&source.schema, edit.action, &rows)?;
        // The engine checks the edit against these, whatever else the token may read.
        let editable = self.entry.access.allow.get(&Permission::Edit).cloned();
        let scope = Scope {
            tables: editable.unwrap_or_else(|| Some(Default::default())),
            ..Scope::clone(&caller.scope)
        };
        let caller = Caller { scope: scope.into(), ..caller };
        // With a key the engine makes it once, on whatever replica it arrives.
        let work = async move { project.engine.edit(&caller, &branch, &source, &ops).await };
        Answer::one(Reply::Edited { commit_id: complete(work).await?, rows: count })
    }
}

#[cfg(test)]
mod tests {
    use tl_graph::{Field, TypeSpec};

    use super::*;

    fn schema() -> Schema {
        vec![
            Field { key: true, ..Field::new("id", TypeSpec::Int) },
            Field::new("name", TypeSpec::Nullable(Box::new(TypeSpec::Str))),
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
            (EditAction::UpsertId, ""),
        ] {
            assert!(decode(&schema(), action, bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn many_rows_come_in_pages() {
        let rows = "{\"id\":1,\"name\":null}\n".repeat(PAGE * 2 + 1);
        assert_eq!(pages(rows.as_bytes()).len(), 3);
        assert_eq!(pages(rows.as_bytes()).concat(), rows.as_bytes());
        assert_eq!(pages(b"").len(), 0);
    }
}
