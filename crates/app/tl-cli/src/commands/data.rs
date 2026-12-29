//! Rows of tables: queries, edits, schemas and changes.
use std::{
    io::{self, IsTerminal, Read, Write},
    sync::Arc,
};

use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray, UInt64Array};
use arrow_ipc::writer::StreamWriter;
use futures_util::TryStreamExt;
use serde_json::Value;
use tl_api::{CommitDelta, EditAction, Parameters, Query, Scalar};
use tl_core::{Result, invalid, runtime};

use crate::{
    args::{EditKind, WatchArgs, WatchFormat},
    output::{self, Format, Reader, either_with, receipt},
    place::Place,
};

fn scalar(value: Value) -> Result<Scalar> {
    let wrong = || invalid("expected a scalar SQL parameter within range");
    Ok(match value {
        Value::Null => Scalar::Null,
        Value::Bool(value) => Scalar::Bool(value),
        Value::String(value) => Scalar::Text(value),
        Value::Number(value) => match (value.as_i64(), value.as_f64()) {
            (Some(value), _) => Scalar::Int(value),
            (None, Some(float)) if value.is_f64() => Scalar::Float(float),
            _ => return Err(wrong()),
        },
        Value::Array(_) | Value::Object(_) => return Err(wrong()),
    })
}

fn parameters(text: Option<&str>) -> Result<Parameters> {
    let mut params = Parameters::default();
    let Some(text) = text else { return Ok(params) };
    match serde_json::from_str(text).map_err(|_| invalid("invalid SQL parameter JSON"))? {
        Value::Array(values) => {
            params.positional = values.into_iter().map(scalar).collect::<Result<_>>()?;
        }
        Value::Object(values) => {
            for (name, value) in values {
                params.named.insert(name, scalar(value)?);
            }
        }
        _ => return Err(invalid("expected a SQL parameter list or object")),
    }
    Ok(params)
}

pub(crate) async fn sql(
    place: &dyn Place,
    statement: String,
    params: Option<&str>,
    format: Format,
) -> Result<u8> {
    let query = Query { statement, parameters: parameters(params)? };
    let rows = place.sql(query, None).await?;
    let mut out = Reader::new(io::stdout());
    match output::rows(&mut out, format, rows).await {
        // What is out already is no complete answer, and another one behind it would not make it one.
        Err(error) if out.started => {
            eprintln!("error: {error}");
            Ok(1)
        }
        done => done.map(|()| 0),
    }
}

/// Rows as one list, or as values one after another.
fn rows(input: impl Read) -> Result<Vec<Value>> {
    let values = serde_json::Deserializer::from_reader(io::BufReader::new(input)).into_iter::<Value>();
    let mut rows = Vec::new();
    for (at, value) in values.enumerate() {
        match value.map_err(|error| invalid(format!("invalid JSON on standard input: {error}")))? {
            Value::Array(list) if at == 0 => rows = list,
            row @ Value::Object(_) => rows.push(row),
            _ => return Err(invalid("expected JSON objects, one for each row")),
        }
    }
    if let Some(at) = rows.iter().position(|row| !row.is_object()) {
        return Err(invalid(format!("row {} is no JSON object", at + 1)));
    }
    Ok(rows)
}

pub(crate) async fn edit(place: &dyn Place, table: &str, kind: EditKind, json: bool) -> Result<u8> {
    let input = io::stdin();
    if input.is_terminal() {
        return Err(invalid("pipe JSON rows into tl edit"));
    }
    let action = match kind {
        EditKind::Append => EditAction::Append,
        EditKind::Upsert => EditAction::Upsert,
        EditKind::Delete => EditAction::Delete,
    };
    let rows = rows(input.lock())?;
    if rows.is_empty() {
        return Err(invalid("standard input has no rows"));
    }
    receipt(&place.edit(table, action, rows).await?, json)
}

pub(crate) async fn schema(place: &dyn Place, commit: Option<String>, json: bool) -> Result<u8> {
    let schema = place.schema(commit).await?;
    either_with(json, &schema, |out| output::schema(out, &schema))
}

pub(crate) async fn watch(place: &dyn Place, args: WatchArgs, json: bool) -> Result<u8> {
    if !args.target.contains(':') {
        return Err(invalid("expected a table target formatted as file.tlane:table"));
    }
    let mut deltas = place.deltas(&args.target, args.since).await?;
    let mut out = Reader::new(io::stdout());
    if args.format == WatchFormat::Arrow && !json {
        let mut writer = StreamWriter::try_new(&mut out, batch(&[])?.schema_ref()).map_err(runtime)?;
        while !writer.get_ref().gone
            && let Some(delta) = deltas.try_next().await?
        {
            writer.write(&batch(&[delta])?).and_then(|()| writer.flush()).map_err(runtime)?;
        }
        writer.finish().map_err(runtime)?;
    } else {
        while !out.gone
            && let Some(delta) = deltas.try_next().await?
        {
            serde_json::to_writer(&mut out, &delta).map_err(runtime)?;
            writeln!(out).and_then(|()| out.flush()).map_err(runtime)?;
        }
    }
    Ok(0)
}

fn batch(deltas: &[CommitDelta]) -> Result<RecordBatch> {
    let text = |of: fn(&CommitDelta) -> Option<&str>| -> ArrayRef {
        Arc::new(deltas.iter().map(of).collect::<StringArray>())
    };
    let count = |of: fn(&CommitDelta) -> u64| -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(deltas.iter().map(of)))
    };
    let lagged: ArrayRef = Arc::new(deltas.iter().map(|delta| Some(delta.lagged)).collect::<BooleanArray>());
    let columns = [
        ("commit_id", text(|delta| Some(&delta.commit_id)), false),
        ("parent_commit_id", text(|delta| delta.parent_commit_id.as_deref()), true),
        ("table", text(|delta| Some(&delta.table)), false),
        ("rows_added", count(|delta| delta.rows_added), false),
        ("rows_updated", count(|delta| delta.rows_updated), false),
        ("rows_deleted", count(|delta| delta.rows_deleted), false),
        ("lagged", lagged, false),
    ];
    RecordBatch::try_from_iter_with_nullable(columns).map_err(runtime)
}

#[test]
fn rows_come_as_a_list_or_one_after_another() {
    let read = |text: &str| rows(text.as_bytes()).map(|rows| rows.len());
    assert_eq!(read("{\"a\":1}\n{\"a\":2}\n").unwrap(), 2);
    assert_eq!(read("[{\"a\":1},{\"a\":2}]").unwrap(), 2);
    assert_eq!(read("").unwrap(), 0);
    for wrong in ["1", "[1]", "{\"a\":1} 2", "{\"a\":", "{\"a\":1}[{}]"] {
        assert!(read(wrong).is_err(), "{wrong}");
    }
}

#[test]
fn parameters_are_scalars_in_a_list_or_an_object() {
    let found = parameters(Some(r#"[1, 1.5, "x", true, null]"#)).unwrap();
    assert_eq!(found.positional.len(), 5);
    assert!(parameters(Some(r#"{"min": 3}"#)).unwrap().named.contains_key("min"));
    for wrong in ["3", "[[1]]", "[18446744073709551615]", "{"] {
        assert!(parameters(Some(wrong)).is_err(), "{wrong}");
    }
}
