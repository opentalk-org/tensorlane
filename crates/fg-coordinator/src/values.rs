//! Values (N→1 results) as stored and as leases read them: a value's catalog row and content
//! (`p.get`), and the lease graph with each committed value its ops take in place (`with_values`).

use arrow_array::{ArrayRef, RecordBatch, cast::AsArray};
use arrow_schema::{Field, Schema};
use fg_logic::ir::{GraphSpec, Node, Param};
use fg_model::fleet::ValueRow;
use fg_model::ids::{Domain, JobId, Key};
use fg_model::part::ValueAt;
use fg_model::record::Query;
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::ipc::writer::StreamWriter;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The catalog row of the committed value `name`.
pub(crate) async fn value_at(s: &crate::Shared, name: &str) -> Result<Option<ValueRow>> {
    let q = Query { filter: Some("name = ?".into()), binds: vec![name.into()], ..Default::default() };
    Ok(s.catalog.rows::<ValueRow>(q).await?.into_iter().next())
}

/// The value of `row` as stored: its column with its field (the codec's tag).
pub(crate) async fn read_value(s: &crate::Shared, row: ValueRow) -> Result<(arrow_schema::Field, ArrayRef)> {
    use lance::deps::datafusion::arrow::ipc::reader::StreamReader;
    let bytes = match (row.inline, &row.blob) {
        (Some(inline), _) => fg_deps_dylib::fg_deps::bytes::Bytes::from(inline),
        (None, blob) => {
            let blob = blob.as_deref().ok_or_else(|| Error::Corrupt(format!("value {}", row.name)))?;
            let span = fg_model::formats::blob_span(&s.blob_info(blob).await?.at);
            fg_store::blobs::read(&s.store, span, 0..span.len).await?
        }
    };
    let mut read = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
    let batch = read.next().ok_or_else(|| Error::Corrupt(format!("value {}: no rows", row.name)))??;
    let i = batch.schema().index_of("value").map_err(|_| Error::Corrupt(row.name.clone()))?;
    Ok((batch.schema().field(i).clone(), batch.column(i).clone()))
}

/// The value `name` through its field path `fields` (`p.get`).
pub(crate) async fn value(s: &crate::Shared, name: &str, fields: &[String]) -> Result<RecordBatch> {
    let row = value_at(s, name).await?.ok_or_else(|| Error::NotFound(format!("value {name}")))?;
    let (_, mut value) = read_value(s, row).await?;
    for f in fields {
        let field = value.as_struct_opt().and_then(|s| s.column_by_name(f)).cloned();
        value = field.ok_or_else(|| Error::Invalid(format!("value {name} has no field {f}")))?;
    }
    Ok(RecordBatch::try_from_iter([("value", value)])?)
}

/// The catalog row of value record `v` a part of `job` names.
pub(crate) fn value_row(v: &fg_model::part::ValueRecord, job: JobId) -> ValueRow {
    let (name, op_key, call_key) = (v.name.clone(), v.op_key, v.call_key);
    let (blob, inline) = match &v.value {
        ValueAt::Blob(hash) => (Some(hash.clone()), None),
        ValueAt::Inline(bytes) => (None, Some(bytes.0.clone())),
    };
    let committed = crate::jobs::now();
    ValueRow { project_id: 1, name, op_key, call_key, blob, inline, job, committed }
}

/// A committed value a lease reads: inline, its column and field; else its blob's hash and address.
pub(crate) enum Stored {
    Inline(Field, ArrayRef),
    Blob(String, [u8; 16]),
}

/// `graph` with each committed value its ops take in place (`later` grants a consumer once its
/// value committed): a `Value` argument becomes a constant (`put`), and its key enters the op's
/// constants, so cell keys and recipes depend on the value read. One not committed stays.
pub(crate) async fn with_values(s: &crate::Shared, graph: &GraphSpec) -> Result<GraphSpec> {
    let mut stored = BTreeMap::new();
    for n in graph.nodes.values() {
        for p in n.leaves() {
            if let Param::Value { value, .. } = p
                && !stored.contains_key(value)
                && let Some(row) = value_at(s, value).await?
            {
                let v = match &row.blob {
                    Some(hash) => Stored::Blob(hash.clone(), s.blob_info(hash).await?.at),
                    None => read_value(s, row).await.map(|(f, a)| Stored::Inline(f, a))?,
                };
                stored.insert(value.clone(), v);
            }
        }
    }
    let mut g = graph.clone();
    for node in g.nodes.values_mut() {
        let (params, constants) = match node {
            Node::Column { params, constants, .. } | Node::Rows { params, constants, .. } => {
                (params, constants)
            }
            Node::Value { params, constants, .. } => (params, constants),
            _ => continue,
        };
        let mut read = vec![];
        params.values_mut().try_for_each(|p| put(p, &stored, &mut read))?;
        if !read.is_empty() {
            let parts: Vec<&[u8]> =
                std::iter::once(&constants.0[..]).chain(read.iter().map(|k| &k.0[..])).collect();
            *constants = Key::derive(Domain::Cell, &parts);
        }
    }
    Ok(g)
}

/// `p` with the value in `stored` it takes as a constant; `read`: the key of each. An inline value
/// is the column its field path selects, keyed by content; a blob value is its blob's address with
/// the field path (`formats::VALUE`) for the node to follow, keyed by the blob's hash and the path:
/// it is never copied into a lease.
pub(crate) fn put(p: &mut Param, stored: &BTreeMap<String, Stored>, read: &mut Vec<Key>) -> Result<()> {
    use arrow_array::{FixedSizeBinaryArray, StringArray, StructArray, cast::AsArray};
    let (value, fields) = match p {
        Param::List(ps) => return ps.iter_mut().try_for_each(|p| put(p, stored, read)),
        Param::Map(ps) => return ps.values_mut().try_for_each(|p| put(p, stored, read)),
        Param::Value { value, fields } => (value, fields),
        _ => return Ok(()),
    };
    let (key, field, array) = match stored.get(value) {
        None => return Ok(()),
        Some(Stored::Inline(field, array)) => {
            let (mut field, mut array) = (field.clone(), array.clone());
            for f in fields.iter() {
                let no = || Error::Invalid(format!("value {value} has no field {f}"));
                let s = array.as_struct_opt().ok_or_else(no)?;
                let (i, child) = s.fields().find(f).ok_or_else(no)?;
                (field, array) = (child.as_ref().clone(), s.column(i).clone());
            }
            (fg_logic::keys::value_keys(array.as_ref())?[0], field, array)
        }
        Some(Stored::Blob(hash, at)) => {
            let path = serde_json::to_string(fields).map_err(|e| Error::Invalid(e.to_string()))?;
            let key = Key::derive(Domain::Cell, &[b"value", hash.as_bytes(), path.as_bytes()]);
            let text = |s: &str| Arc::new(StringArray::from(vec![s])) as ArrayRef;
            let at = Arc::new(FixedSizeBinaryArray::try_from_iter([at].into_iter())?) as ArrayRef;
            let blob = StructArray::try_from(vec![("hash", text(hash)), ("name", text(value)), ("at", at)])?;
            let field = Field::new("value", arrow_array::Array::data_type(&blob).clone(), false);
            (
                key,
                field.with_metadata([(fg_model::formats::VALUE.to_owned(), path)].into()),
                Arc::new(blob) as _,
            )
        }
    };
    let schema = Arc::new(Schema::new(vec![field.with_name("value")]));
    let mut w = StreamWriter::try_new(vec![], &schema)?;
    w.write(&RecordBatch::try_new(schema.clone(), vec![array])?)?;
    w.finish()?;
    let hex = w.into_inner()?.iter().map(|b| format!("{b:02x}")).collect();
    read.push(key);
    *p = Param::Constant { hash: key, value: hex };
    Ok(())
}

/// Column `n`'s recipe in `graph` (`with_values`: from the values it reads): its column, op key, recipe key, arguments and op name.
pub(crate) fn recipe(
    graph: &GraphSpec,
    n: &fg_logic::ir::Name,
) -> Option<(String, Key, Key, fg_model::record::Args, String)> {
    let (fg_logic::ir::Name::Column { column, .. }, Some(node @ Node::Column { op, constants, params, .. })) =
        (n, graph.nodes.get(n))
    else {
        return None;
    };
    let args = node.columns().into_iter().map(String::from).collect();
    let recipe =
        fg_logic::keys::recipe_key(&op.op_key, &constants.0, &fg_logic::keys::binding(params.values()));
    Some((column.clone(), op.op_key, recipe, fg_model::record::Args(args), op.name.clone()))
}
