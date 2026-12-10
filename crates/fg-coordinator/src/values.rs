//! Values (N→1 results) as stored and as leases read them (`p.get`, `with_values`), plus `HeadCache`.

use crate::blobs;
use crate::catalog::Catalog;
use crate::sql_srv as sql;
use crate::tables::Change;
use arrow_array::{ArrayRef, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_logic::ir::{GraphSpec, Name, Node, Param};
use fg_model::fleet::ValueRow;
use fg_model::ids::{Domain, JobId, Key, TableId};
use fg_model::part::ValueAt;
use fg_model::record::{Args, Query};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::ipc::writer::StreamWriter;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tokio::sync::OnceCell;

/// The catalog row of the committed value `name`.
pub(crate) async fn value_at(s: &crate::Shared, name: &str) -> Result<Option<ValueRow>> {
    let q = Query { filter: Some("edge_hash = ?".into()), binds: vec![name.into()], ..Default::default() };
    Ok(s.catalog.rows::<ValueRow>(q).await?.into_iter().next())
}

/// The value of `row` as stored: its column with its field (the codec's tag).
pub(crate) async fn read_value(s: &crate::Shared, row: ValueRow) -> Result<(Field, ArrayRef)> {
    use lance::deps::datafusion::arrow::ipc::reader::StreamReader;
    let bytes = match (row.inline, &row.blob) {
        (Some(inline), _) => fg_deps_dylib::fg_deps::bytes::Bytes::from(inline),
        (None, blob) => {
            let blob = blob.as_deref().ok_or_else(|| Error::Corrupt(format!("value {}", row.edge_hash)))?;
            let span = fg_model::formats::blob_span(&s.blob_info(blob).await?.at);
            blobs::read(&s.store, span, 0..span.len).await?
        }
    };
    let mut read = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
    let batch = read.next().ok_or_else(|| Error::Corrupt(format!("value {}: no rows", row.edge_hash)))??;
    let i = batch.schema().index_of("value").map_err(|_| Error::Corrupt(row.edge_hash.clone()))?;
    Ok((batch.schema().field(i).clone(), batch.column(i).clone()))
}

/// The value `name` through its field path `fields` (`p.get`).
pub(crate) async fn value(s: &crate::Shared, name: &str, fields: &[String]) -> Result<RecordBatch> {
    let row = value_at(s, name).await?.ok_or_else(|| Error::NotFound(format!("value {name}")))?;
    let (mut field, mut value) = read_value(s, row).await?;
    for f in fields {
        let col = value.as_struct_opt().and_then(|s| s.column_by_name(f)).cloned();
        let child = match field.data_type() {
            DataType::Struct(fs) => fs.iter().find(|c| c.name() == f).cloned(),
            _ => None,
        };
        let (Some(child), Some(col)) = (child, col) else {
            return Err(Error::Invalid(format!("value {name} has no field {f}")));
        };
        (field, value) = (child.as_ref().clone(), col);
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(vec![field.with_name("value")])), vec![value])?)
}

/// The catalog row of value record `v` a part of `job` names.
pub(crate) fn value_row(v: &fg_model::part::ValueRecord, job: JobId) -> ValueRow {
    let (blob, inline) = match &v.value {
        ValueAt::Blob(hash) => (Some(hash.clone()), None),
        ValueAt::Inline(bytes) => (None, Some(bytes.0.clone())),
    };
    ValueRow {
        edge_hash: v.name.clone(),
        op_key: v.op_key,
        call_key: v.call_key,
        blob,
        inline,
        job,
        committed: crate::jobs::now(),
    }
}

/// A committed value a lease reads: inline column+field, or blob hash+address.
pub(crate) enum Stored {
    Inline(Field, ArrayRef),
    Blob(String, [u8; 16]),
}

/// `graph` with each committed value substituted as a constant whose key enters the op's constants.
pub(crate) async fn with_values(s: &crate::Shared, graph: &GraphSpec) -> Result<GraphSpec> {
    let mut stored = BTreeMap::new();
    for p in graph.nodes.values().flat_map(Node::leaves) {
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
    let mut g = graph.clone();
    for node in g.nodes.values_mut() {
        let (op, params, constants) = match node {
            Node::Column { op, params, constants, .. }
            | Node::Rows { op, params, constants, .. }
            | Node::Value { op, params, constants, .. }
            | Node::Actor { op, params, constants, .. } => (op, params, constants),
            _ => continue,
        };
        let mut read = vec![];
        params.values_mut().chain(op.init.values_mut()).try_for_each(|p| put(p, &stored, &mut read))?;
        if !read.is_empty() {
            let parts: Vec<&[u8]> =
                std::iter::once(&constants.0[..]).chain(read.iter().map(|k| &k.0[..])).collect();
            *constants = Key::derive(Domain::Cell, &parts);
        }
    }
    Ok(g)
}

/// Substitutes a committed value into `p` as a constant, recording its key in `read`.
pub(crate) fn put(p: &mut Param, stored: &BTreeMap<String, Stored>, read: &mut Vec<Key>) -> Result<()> {
    use arrow_array::{FixedSizeBinaryArray, StringArray, StructArray};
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
            let field = Field::new("value", arrow_array::Array::data_type(&blob).clone(), false)
                .with_metadata([(fg_model::formats::VALUE.to_owned(), path)].into());
            (key, field, Arc::new(blob) as _)
        }
    };
    let schema = Arc::new(Schema::new(vec![field.with_name("value")]));
    let mut w = StreamWriter::try_new(vec![], &schema)?;
    w.write(&RecordBatch::try_new(schema.clone(), vec![array])?)?;
    w.finish()?;
    read.push(key);
    *p = Param::Constant { hash: key, value: w.into_inner()?.iter().map(|b| format!("{b:02x}")).collect() };
    Ok(())
}

/// Column `n`'s recipe in `graph`: `(column, op_key, recipe_key, args, op_name)`.
pub(crate) fn recipe(graph: &GraphSpec, n: &Name) -> Option<(String, Key, Key, Args, String)> {
    let (Name::Column { column, .. }, Some(node @ Node::Column { op, constants, params, .. })) =
        (n, graph.nodes.get(n))
    else {
        return None;
    };
    let args = node.columns().into_iter().map(String::from).collect();
    let r = fg_logic::keys::recipe_key(&op.op_key, &constants.0, &fg_logic::keys::binding(params.values()));
    Some((column.clone(), op.op_key, r, Args(args), op.name.clone()))
}

/// Head and stored schema per table.
#[derive(Default)]
pub struct HeadCache(Mutex<HashMap<TableId, (u64, SchemaRef)>>);

impl HeadCache {
    fn get(&self, t: TableId, head: Option<u64>) -> Option<SchemaRef> {
        self.0.lock().unwrap().get(&t).filter(|(v, _)| Some(*v) == head).map(|(_, s)| s.clone())
    }

    fn put(&self, t: TableId, head: Option<u64>, schema: &SchemaRef) {
        if let Some(v) = head {
            self.0.lock().unwrap().insert(t, (v, schema.clone()));
        }
    }

    pub fn has(&self, t: TableId, head: Option<u64>) -> bool {
        self.get(t, head).is_some()
    }

    /// The schema of `name` at `head`: cached, or read once through the SQL provider.
    pub async fn schema(
        &self,
        ctx: &SessionContext,
        t: TableId,
        name: &str,
        head: Option<u64>,
    ) -> Result<SchemaRef> {
        if let Some(s) = self.get(t, head) {
            return Ok(s);
        }
        let table = ctx.table_provider(sql::table_ref(name)).await;
        let schema = table.map_err(|e| Error::Failed(format!("table {name}: {e}")))?.schema();
        self.put(t, head, &schema);
        Ok(schema)
    }

    /// The schema of `name` at `head`, avoiding a DataFusion session for committed user tables.
    pub async fn schema_of(
        &self,
        store: &Store,
        catalog: &Catalog,
        ctx: &OnceCell<SessionContext>,
        t: TableId,
        name: &str,
        head: Option<u64>,
    ) -> Result<SchemaRef> {
        if let Some(s) = self.get(t, head) {
            return Ok(s);
        }
        match head {
            Some(v) if !name.starts_with("fg.") => {
                let schema = sql::table_schema(store, catalog, t, v).await?;
                self.put(t, Some(v), &schema);
                Ok(schema)
            }
            None if !name.starts_with("fg.") => {
                let ctx = ctx.get_or_try_init(|| sql::context(store, catalog)).await?;
                match ctx.table_provider(sql::table_ref(name)).await {
                    Ok(table) => Ok(table.schema()),
                    Err(_) => Ok(Arc::new(arrow_schema::Schema::empty())),
                }
            }
            _ => {
                self.schema(ctx.get_or_try_init(|| sql::context(store, catalog)).await?, t, name, head).await
            }
        }
    }

    /// The stored schema of `t`: cached (kept current by rounds/edits), or read once via SQL.
    pub async fn stored(&self, store: &Store, catalog: &Catalog, t: TableId) -> Result<SchemaRef> {
        if let Some((_, s)) = self.0.lock().unwrap().get(&t) {
            return Ok(s.clone());
        }
        if let Some(v) = catalog.head(t).await? {
            let schema = sql::table_schema(store, catalog, t, v).await?;
            self.put(t, Some(v), &schema);
            return Ok(schema);
        }
        let name = catalog.table_row(t).await?.name;
        self.schema(&sql::context(store, catalog).await?, t, &name, None).await
    }

    /// Seeds `t` at `head` from a freshly written fragment schema (no recipes), adding `_job`.
    pub fn seed(&self, t: TableId, head: u64, fragment: &Schema) {
        let mut fields: Vec<_> = fragment.fields().iter().cloned().collect();
        if fragment.field_with_name("_job").is_err() {
            fields.push(Arc::new(Field::new("_job", DataType::Utf8, true)));
        }
        self.0.lock().unwrap().insert(t, (head, Arc::new(Schema::new(fields))));
    }

    /// Updates `t` after an append of `fragment` advancing `prev` to `head` without schema edits.
    pub fn appended(&self, t: TableId, prev: Option<u64>, head: u64, fragment: &Schema) {
        let mut cache = self.0.lock().unwrap();
        match (prev, cache.get_mut(&t)) {
            (Some(p), Some((v, schema))) if *v == p && head == p + 1 => {
                match Schema::try_merge([schema.as_ref().clone(), fragment.clone()]) {
                    Ok(merged) => (*v, *schema) = (head, Arc::new(merged)),
                    Err(_) => _ = cache.remove(&t),
                }
            }
            (None, _) if head == 1 => {
                drop(cache);
                self.seed(t, head, fragment);
            }
            _ => _ = cache.remove(&t),
        }
    }

    /// A round committed `changes`, moving each table to the head in `heads`.
    pub fn committed(&self, changes: &[Change], heads: &BTreeMap<TableId, u64>) {
        let mut cache = self.0.lock().unwrap();
        for c in changes {
            let (Some(&head), Some((v, s))) = (heads.get(&c.table), cache.get_mut(&c.table)) else {
                continue;
            };
            let schemas =
                std::iter::once(s.as_ref().clone()).chain(c.files.iter().map(|f| f.schema.as_ref().clone()));
            match Schema::try_merge(schemas) {
                Ok(merged) => (*v, *s) = (head, Arc::new(merged)),
                Err(_) => _ = cache.remove(&c.table),
            }
        }
    }

    /// Advances `t`'s cached schema version after a schema-preserving edit (e.g., delete).
    pub fn bumped(&self, t: TableId, prev: Option<u64>, head: u64) {
        let mut cache = self.0.lock().unwrap();
        match (prev, cache.get_mut(&t)) {
            (Some(p), Some((v, _))) if *v == p => *v = head,
            _ => _ = cache.remove(&t),
        }
    }

    pub fn forget(&self, t: TableId) {
        self.0.lock().unwrap().remove(&t);
    }
}

pub(crate) async fn register_system_datasets(
    ctx: &lance::deps::datafusion::prelude::SessionContext,
    store: &fg_store::objstore::Store,
    catalog: &crate::catalog::Catalog,
) -> Result<()> {
    use crate::sql_tbl::{BatchStream, parse_schema, table_provider_with_schema, table_schema_with};
    use crate::tables::{CALLS, ERRORS, LOGS};
    use arrow_array::RecordBatch;
    use arrow_schema::{Field, Schema};
    use lance::deps::datafusion::{
        catalog::{TableProvider, streaming::StreamingTable},
        common::TableReference,
        physical_plan::streaming::PartitionStream,
    };
    let specs = [
        (
            ERRORS,
            "job utf8?, op utf8?, call utf8?, attempts u32?, error_type utf8?, message utf8?, traceback utf8?, time ts?, _id utf8?, _pos pos?",
        ),
        (
            CALLS,
            "id utf8?, job utf8?, op utf8?, op_key utf8?, call_key utf8?, partition u32?, worker utf8?, attempt u32?, started ts?, finished ts?, status utf8?, rows_in u64?, rows_out u64?, rows_cached u64?, cursor utf8?, gpu_seconds f64?, wait_s f64?, blob_s f64?, worker_s f64?, transfer_s f64?, bytes_in u64?, bytes_out u64?, peak_ram_bytes u64?, peak_vram_bytes u64?, args utf8?, _id utf8?, _pos pos?",
        ),
        (
            LOGS,
            "job utf8?, op utf8?, worker utf8?, process utf8?, time ts?, stream utf8?, line utf8?, _id utf8?, _pos pos?",
        ),
    ];
    for (full, cols) in specs {
        let (short, canon) = (full.trim_start_matches("fg."), parse_schema(cols));
        let head = match catalog.table_id(full).await? {
            Some(t) => catalog.head(t).await?.map(|v| (t, v)),
            None => None,
        };
        let p: std::sync::Arc<dyn TableProvider> = match head {
            None => {
                let st: std::sync::Arc<dyn PartitionStream> = std::sync::Arc::new(BatchStream(
                    canon.clone(),
                    vec![RecordBatch::new_empty(canon.clone())],
                ));
                std::sync::Arc::new(
                    StreamingTable::try_new(canon, vec![st]).map_err(|e| Error::Failed(e.to_string()))?,
                )
            }
            Some((t, v)) => {
                let stored = table_schema_with(store, catalog, t, v, &[]).await?;
                let by_name: BTreeMap<_, _> =
                    stored.fields().iter().map(|f| (f.name().as_str(), f.as_ref())).collect();
                let mut fields: Vec<Field> = canon
                    .fields()
                    .iter()
                    .map(|cf| match by_name.get(cf.name().as_str()) {
                        Some(sf) => (*sf).clone().with_nullable(sf.is_nullable() || cf.is_nullable()),
                        None => (**cf).clone(),
                    })
                    .collect();
                for sf in stored.fields() {
                    if !fields.iter().any(|f| f.name() == sf.name()) {
                        fields.push((**sf).clone().with_nullable(true));
                    }
                }
                table_provider_with_schema(
                    store,
                    catalog,
                    t,
                    v,
                    &[],
                    std::sync::Arc::new(Schema::new(fields)),
                )?
            }
        };
        ctx.register_table(TableReference::partial("fg", short), p)
            .map_err(|e| Error::Failed(e.to_string()))?;
    }
    Ok(())
}
