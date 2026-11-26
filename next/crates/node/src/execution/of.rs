//! `t.of(T)`: the rows of a yields table whose `type` is `T`, with `T`'s fields as columns.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{Array, AsArray, BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{Schema, SchemaRef};
use async_trait::async_trait;
use fg_core::{Error, Result, StoredKey};
use fg_graph::GraphIndex;
use fg_protocol::{Msg, NodeKind, RowKind};

use crate::execution::expand::Scope;
use crate::execution::publish::{PartBody, Trigger};
use crate::execution::runtime::Ctx;
use crate::execution::stage::{Outlets, Produced, StageSpec, Unit, UnitKind, Variant};
use crate::execution::util::{is_user_column, replace_schema};

pub struct OfOp {
    base: String,
    table: String,
    type_name: String,
    /// `None` for `dict`: every non-null column.
    fields: Option<Vec<String>>,
    schema: Option<SchemaRef>,
    scope: Option<Scope>,
    saw_rows: AtomicBool,
    has_open: AtomicBool,
    out: Option<Outlets>,
}

impl OfOp {
    pub fn new(_ctx: &Ctx, spec: &StageSpec, index: &GraphIndex<'_>, out: Outlets) -> Result<OfOp> {
        let node = index.try_node(&spec.node)?;
        let NodeKind::Of {
            table,
            type_name,
            fields,
            schema,
        } = &node.kind
        else {
            return Err(Error::Planning(format!("{} is not an of()", node.id)));
        };
        let out_table = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("{} has no table", node.id)))?;
        let schema = schema
            .as_ref()
            .map(|hex| fg_store::tables::columns::of_schema(out_table, hex).map(Arc::new))
            .transpose()?;
        let (base, table, type_name, fields) = (
            table.clone(),
            out_table.to_string(),
            type_name.clone(),
            fields.clone(),
        );
        let scope = Scope::of(index, &node.id);
        Ok(OfOp {
            base,
            table,
            type_name,
            fields,
            schema,
            scope,
            saw_rows: AtomicBool::new(false),
            has_open: AtomicBool::new(false),
            out: Some(out),
        })
    }

    fn mask(&self, b: &RecordBatch) -> Option<BooleanArray> {
        let t = b.column_by_name("type")?.as_string_opt::<i32>()?;
        Some(
            (0..t.len())
                .map(|i| Some(!t.is_null(i) && t.value(i) == self.type_name))
                .collect(),
        )
    }

    /// Rows of type `T`: system columns and `T`'s fields (for `dict`, every non-null column
    /// including the yield table's `type` column).
    fn select(&self, b: &RecordBatch) -> Result<RecordBatch> {
        let Some(mask) = self.mask(b) else {
            return Ok(b.slice(0, 0));
        };
        let f = filter_record_batch(b, &mask).map_err(Error::storage)?;
        let f = match &self.scope {
            Some(w) => w.apply(&f)?,
            None => f,
        };
        let keep: Vec<usize> = (0..f.num_columns())
            .filter(|&i| {
                let name = f.schema().field(i).name().clone();
                if !is_user_column(&name) {
                    return name.starts_with('_') && !name.starts_with("__fg_");
                }
                match &self.fields {
                    Some(fs) => fs.contains(&name),
                    None => f.column(i).null_count() < f.num_rows(),
                }
            })
            .collect();
        f.project(&keep).map_err(Error::storage)
    }
}

#[async_trait]
impl Variant for OfOp {
    async fn misses(
        &self,
        _ctx: &Ctx,
        rows: &RecordBatch,
        _keys: &[StoredKey],
    ) -> Result<Vec<Unit>> {
        let any = self.mask(rows).is_some_and(|m| m.true_count() > 0);
        Ok(if any {
            vec![Unit {
                rows: rows.clone(),
                keys: Vec::new(),
                kind: UnitKind::Rows,
            }]
        } else {
            Vec::new()
        })
    }

    async fn call(&self, _ctx: &Ctx, unit: Unit) -> Result<Produced> {
        let rows = self.select(&unit.rows)?;
        self.saw_rows
            .fetch_or(rows.num_rows() > 0, Ordering::Relaxed);
        Ok(Produced {
            rows: Some(rows),
            ..Produced::empty()
        })
    }

    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>> {
        if input != self.base {
            return Ok(None);
        }
        match &msg.kind {
            RowKind::Fresh => {
                let batch = self.select(&msg.batch)?;
                if batch.num_rows() > 0 {
                    self.saw_rows.store(true, Ordering::Relaxed);
                    if let Some(out) = &self.out {
                        let fields = batch.schema().fields().clone();
                        let rows = replace_schema(batch, Arc::new(Schema::new(fields)))?;
                        out.rows(&self.table, rows, false, Vec::new(), None).await?;
                        self.has_open.store(true, Ordering::Relaxed);
                    }
                }
                Ok(Some(Vec::new()))
            }
            RowKind::Replayed => {
                let existing = ctx
                    .lease
                    .outputs
                    .get(&self.table)
                    .is_some_and(|h| ctx.body.get(h.schema).is_ok_and(|b| !b.is_empty()));
                let batch = self.select(&msg.batch)?;
                if batch.num_rows() > 0 {
                    self.saw_rows.store(true, Ordering::Relaxed);
                    if let Some(out) = &self.out {
                        if existing {
                            out.emit(Msg {
                                batch,
                                kind: RowKind::Replayed,
                                fragment: None,
                            })
                            .await?;
                        } else {
                            let fields = batch.schema().fields().clone();
                            let rows = replace_schema(batch, Arc::new(Schema::new(fields)))?;
                            out.rows(&self.table, rows, false, Vec::new(), None).await?;
                            self.has_open.store(true, Ordering::Relaxed);
                        }
                    }
                }
                Ok(Some(Vec::new()))
            }
            RowKind::FragmentEnd { .. } => {
                // Close `self.table`'s open base file (emitting its own `FragmentEnd`), and do
                // not forward the yields table's `FragmentEnd` (whose fragment id and row count
                // belong to the base table, not `self.table`).
                if let Some(out) = &self.out {
                    out.close_base(&self.table, Trigger::FragmentClosed).await?;
                    if ctx.plan.follow
                        && (!out.readers.is_empty() || out.live.is_some())
                        && self.has_open.swap(false, Ordering::Relaxed)
                    {
                        ctx.publisher.flush().await?;
                    }
                }
                Ok(Some(Vec::new()))
            }
            RowKind::Settled(_) => {
                if let Some(out) = &self.out {
                    out.close_base(&self.table, Trigger::Interval).await?;
                    if ctx.plan.follow
                        && (!out.readers.is_empty() || out.live.is_some())
                        && self.has_open.swap(false, Ordering::Relaxed)
                    {
                        ctx.publisher.flush().await?;
                    }
                    out.emit(msg.clone()).await?;
                }
                Ok(Some(Vec::new()))
            }
            RowKind::Deleted => {
                let batch = match (&self.scope, msg.batch.column_by_name("type")) {
                    (_, Some(_)) => self.select(&msg.batch)?,
                    (Some(w), None) => w.apply(&msg.batch)?,
                    (None, None) => msg.batch.clone(),
                };
                if let (true, Some(out)) = (batch.num_rows() > 0, &self.out) {
                    out.send(
                        Msg {
                            batch,
                            kind: RowKind::Deleted,
                            fragment: msg.fragment,
                        },
                        msg.fragment,
                    )
                    .await?;
                }
                Ok(Some(Vec::new()))
            }
            _ => Ok(None),
        }
    }

    /// A new table with no rows of `T` still gets `T`'s declared columns.
    async fn end(&mut self, ctx: &Ctx, _out: &Outlets) -> Result<()> {
        self.out.take();
        let Some(schema) = &self.schema else {
            return Ok(());
        };
        let new = ctx
            .lease
            .outputs
            .get(&self.table)
            .is_none_or(|h| ctx.body.get(h.schema).map_or(true, |b| b.is_empty()));
        if self.saw_rows.load(Ordering::Relaxed) || !new {
            return Ok(());
        }
        // plan gap: "an empty Append with Part.schema" is sent as an Append with no files and
        // an empty inline batch.
        let part = crate::execution::stream::append_part(&self.table);
        let inline = Some(RecordBatch::new_empty(schema.clone()));
        ctx.publisher.add_with(
            part,
            PartBody {
                inline,
                ids: None,
                schema: Some(schema.clone()),
                known: Vec::new(),
                yielded: None,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    fn op(fields: Option<Vec<String>>) -> OfOp {
        OfOp {
            base: "y".into(),
            table: "t".into(),
            type_name: "A".into(),
            fields,
            schema: None,
            scope: None,
            saw_rows: AtomicBool::new(false),
            has_open: AtomicBool::new(false),
            out: None,
        }
    }

    fn batch() -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("type", DataType::Utf8, true),
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Int64, true),
            Field::new("__fg_index", DataType::Int64, true),
        ]);
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            Arc::new(StringArray::from(vec![Some("A"), Some("B"), Some("A")])),
            Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3)])),
            Arc::new(Int64Array::from(vec![None, Some(5), None])),
            Arc::new(Int64Array::from(vec![0, 1, 2])),
        ];
        RecordBatch::try_new(Arc::new(schema), cols).unwrap()
    }

    #[test]
    fn select_keeps_rows_of_the_type_and_its_fields() {
        let b = op(Some(vec!["x".into()])).select(&batch()).unwrap();
        assert_eq!(b.num_rows(), 2);
        let names: Vec<String> = b
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, vec!["_id", "x"]);
    }

    #[test]
    fn select_for_dict_drops_all_null_columns() {
        let b = op(None).select(&batch()).unwrap();
        let names: Vec<String> = b
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, vec!["_id", "type", "x"]);
    }

    #[test]
    fn select_without_type_is_empty() {
        let b = batch().project(&[0, 2]).unwrap();
        assert_eq!(op(None).select(&b).unwrap().num_rows(), 0);
    }
}
