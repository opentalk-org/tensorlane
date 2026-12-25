//! An ordered relational operation over the projected slots of one assignment.
use super::{Emission, Output, Projection, Streams, Task, worker_fields};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Schema as ArrowSchema, SchemaRef};
use futures_core::{Stream, stream::BoxStream};
use futures_util::{TryStreamExt, future::try_join_all, stream};
use std::sync::Arc;
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_graph::{Field, OpKind, OpNode, Schema, SlotKey, SqlSpec};
use tl_work::MaskSpec;

pub(super) struct Relation {
    pub(super) names: Vec<SlotKey>,
    pub(super) fields: Schema,
    // Output ordinal to the dense projection. Absent nullable fields have
    // no assigned slot, so a writer may even supply only its row domain.
    pub(super) order: Vec<Option<usize>>,
}

impl Relation {
    // Metadata alone can supply 65,536 rows. Allocate synthesized nulls in
    // roughly 8 MiB pages before slicing would retain a large backing array.
    fn page_rows(&self, target: &ArrowSchema) -> usize {
        if self.fields.len() == self.order.len() {
            return usize::MAX;
        }
        let mut bytes = 0usize;
        for (field, slot) in target.fields.iter().zip(&self.order) {
            if slot.is_some() {
                continue;
            }
            // Fixed lists allocate the full child plus its validity bitmap.
            // A null string, binary or variable list needs only offsets.
            let width = match field.data_type() {
                DataType::FixedSizeList(child, n) => {
                    let n = *n as usize;
                    n.saturating_mul(child.data_type().primitive_width().unwrap_or(1))
                        .saturating_add(n.div_ceil(8))
                }
                DataType::FixedSizeBinary(n) => *n as usize,
                ty => ty.primitive_width().unwrap_or(4),
            };
            bytes = bytes.saturating_add(width).saturating_add(1);
        }
        // Splitting a projected block can charge the same source buffers
        // repeatedly. Keep one ordinary block together when it fits.
        let min = if self.fields.is_empty() || bytes > (128 << 20) / 2048 { 1 } else { 2048 };
        ((8 << 20) / bytes).max(min)
    }

    pub(super) fn expected(&self) -> Result<arrow_schema::Fields> {
        if self.fields.is_empty() { Ok(Default::default()) } else { worker_fields(&self.fields) }
    }
}

// Numeric order is significant even for identical repeated spreads. The root
// slot carries cardinality and is never exposed as a user column.
pub(super) fn relations(op: &OpNode, fields: &Map<SlotKey, Field>) -> Result<Vec<Relation>> {
    let inputs = &op.inputs;
    let sql = match &op.kind {
        OpKind::Sql(spec) => Some(spec),
        OpKind::Union => None,
        _ => return Err(invalid("expected assigned SQL or Union")),
    };
    let output = op.outputs.get("").ok_or_else(|| invalid("missing relational output"))?;
    let roots = inputs.values().filter(|r| r.column.is_none()).count();
    if sql.is_some_and(|s| s.columns.len() != roots)
        || sql.is_none() && roots == 0
        || fields.len() != inputs.len() - roots
    {
        return Err(invalid("relational input count mismatch"));
    }
    let mut result = Vec::with_capacity(roots);
    let mut projected = 0;
    for i in 0..roots {
        let root = if sql.is_some() { format!("$in{i}") } else { i.to_string() };
        if inputs.get(&root).is_none_or(|r| r.column.is_some()) {
            return Err(invalid("missing relational domain"));
        }
        let mut names = vec![root.clone()];
        let mut columns = Vec::new();
        let mut unique = Set::new();
        let mut order = Vec::new();
        // SQL names a dense input projection independent of the result
        // width. Only Union slots have a destination type to reconcile.
        let (names_in, fields_out) = match sql {
            Some(spec) => (spec.columns[i].as_slice(), &[][..]),
            None => (&[][..], output.as_slice()),
        };
        let projection =
            names_in.iter().map(|name| (name, None)).chain(fields_out.iter().map(|f| (&f.name, Some(&f.ty))));
        for (j, (name, destination)) in projection.enumerate() {
            // The compiler resolved each writer's names to *output* ordinals.
            // InputRef.column still points at the original producer column,
            // whose label may differ (e.g. two extended fields named value).
            let slot = format!("{root}.{j}");
            let Some(reference) = inputs.get(&slot) else {
                if matches!(destination, Some(tl_graph::TypeSpec::Nullable(_))) {
                    order.push(None);
                    continue;
                }
                return Err(invalid("missing relational projection"));
            };
            let mut field =
                fields.get(&slot).ok_or_else(|| invalid("missing relational projection"))?.clone();
            if let Some(ty) = destination {
                if !ty.accepts(&field.ty) {
                    return Err(invalid("incompatible Union column"));
                }
                order.push(Some(columns.len()));
            }
            field.name.clone_from(name);
            if reference.column.is_none() || !unique.insert(field.name.clone()) {
                return Err(invalid("duplicate or misbound relational field"));
            }
            columns.push(field);
            names.push(slot);
        }
        projected += columns.len();
        if sql.is_some_and(|s| s.system_inputs.contains(&root)) {
            columns.extend(tl_graph::ROW_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
        }
        result.push(Relation { names, fields: columns, order });
    }
    if projected != fields.len() {
        return Err(invalid("foreign relational projection"));
    }
    Ok(result)
}

fn batch(schema: SchemaRef, values: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    RecordBatch::try_new_with_options(schema, values, &RecordBatchOptions::new().with_row_count(Some(rows)))
        .map_err(runtime)
}

fn pages(
    projection: Projection<BoxStream<'static, Result<RecordBatch>>>,
    fields: &Schema,
) -> BoxStream<'static, Result<RecordBatch>> {
    let names: Vec<_> = fields.iter().map(|f| f.name.clone()).collect();
    Box::pin(stream::try_unfold((projection, names), |(mut input, names)| async move {
        let Some(pages) = input.next().await? else { return Ok(None) };
        let rows = pages[0].num_rows();
        let mut fields = Vec::with_capacity(names.len());
        let mut columns = Vec::with_capacity(names.len());
        for (page, name) in pages[1..].iter().zip(&names) {
            fields.push(page.schema_ref().field(0).clone().with_name(name));
            columns.push(page.column(0).clone());
        }
        // The row slot is normally empty. A query observing row identity
        // receives the stored metadata together, after its projected values.
        fields.extend(pages[0].schema_ref().fields().iter().map(|f| f.as_ref().clone()));
        columns.extend_from_slice(pages[0].columns());
        let page = batch(Arc::new(ArrowSchema::new(fields)), columns, rows)?;
        Ok(Some((page, (input, names))))
    }))
}

fn cast(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target {
        return Ok(array.clone());
    }
    cast_with_options(array, target, &CastOptions { safe: false, ..Default::default() }).map_err(runtime)
}

async fn emit(output: &mut impl Output, total: &mut u64, batch: RecordBatch) -> Result<()> {
    *total =
        total.checked_add(batch.num_rows() as u64).ok_or_else(|| invalid("relational row count overflow"))?;
    output.emit(Emission { group: None, batch, parent: None, port: None }).await
}

/// Execute one ordered SQL or Union unit. Only the host-supplied view
/// interprets SQL. Return the number of rows delivered through a complete EOF.
pub async fn relational<B>(
    task: Task<'_>,
    inputs: &impl Streams<Input = BoxStream<'static, Result<RecordBatch>>>,
    fields: &Map<SlotKey, Field>,
    view: impl Fn(&SqlSpec, Vec<(Schema, BoxStream<'static, Result<RecordBatch>>)>) -> Result<B> + Send + Sync,
    output: &mut impl Output,
) -> Result<u64>
where
    B: Stream<Item = Result<RecordBatch>> + Send,
{
    super::driver::check(task)?;
    let assigned = match (&task.stage.mask, &task.stage.work) {
        (MaskSpec::None, _) => true,
        (MaskSpec::Changes(changes), tl_work::WorkKind::Selected) => {
            task.operation.selection_slot().is_some()
                && matches!(changes.as_slice(),[change] if task.units.contains(&change.unit))
        }
        _ => false,
    };
    if task.units.len() != 1 || !assigned {
        return Err(invalid("expected a complete relation or a selected SQL input page"));
    }
    let unit = task.units.first().unwrap();
    let op = task.operation;
    let schema = &op.outputs[""];
    let target = Arc::new(ArrowSchema::new(worker_fields(schema)?));
    let mut total = 0;
    if let OpKind::Loop { stop_cond, .. } = &op.kind {
        // One loop iteration's stop decision: one `true` row stops after
        // the iteration, no row continues. Each input holds one value.
        if op.loop_stage() != Some(tl_graph::LoopStage::Until) {
            return Err(invalid("expected a loop stop decision"));
        }
        let mut values = Vec::with_capacity(op.inputs.len());
        for slot in op.inputs.keys() {
            let mut input = Projection::open(task, inputs, unit, std::slice::from_ref(slot)).await?;
            let mut arrays = Vec::new();
            while let Some(pages) = input.next().await? {
                arrays.push(pages[0].column(0).clone());
            }
            let parts: Vec<&dyn arrow_array::Array> = arrays.iter().map(|a| a.as_ref()).collect();
            let array = if parts.is_empty() {
                Err(invalid("until requires exactly one non-null value per input"))
            } else {
                arrow_select::concat::concat(&parts).map_err(runtime)
            };
            values.push((slot.as_str(), array));
        }
        let decision = super::until::evaluate(stop_cond.as_deref(), values.into_iter())?
            .ok_or_else(|| invalid("missing until condition"))?;
        let stop = arrow_array::cast::AsArray::as_boolean(decision.column(0)).value(0);
        if stop {
            let page = RecordBatch::try_new(target, decision.columns().to_vec()).map_err(runtime)?;
            emit(output, &mut total, page).await?;
        }
        return Ok(total);
    }
    let sources = relations(op, fields)?;
    if let OpKind::Sql(spec) = &op.kind {
        let tables = try_join_all(sources.into_iter().map(|source| async move {
            let input = Projection::open(task, inputs, unit, &source.names).await?;
            let stream = pages(input, &source.fields);
            Ok::<_, tl_core::Error>((source.fields, stream))
        }))
        .await?;
        let mut stream = std::pin::pin!(view(spec, tables)?);
        while let Some(page) = stream.try_next().await? {
            validate(&page, &target, spec)?;
            emit(output, &mut total, page).await?;
        }
    } else {
        for source in sources {
            let expected = source.expected()?;
            let limit = source.page_rows(&target);
            let mut input = Projection::open(task, inputs, unit, &source.names).await?;
            while let Some(pages) = input.next().await? {
                let rows = pages[0].num_rows();
                for start in (0..rows).step_by(limit) {
                    let len = limit.min(rows - start);
                    let slices;
                    let values = if len == rows || expected.is_empty() {
                        &pages[1..]
                    } else {
                        slices = pages[1..].iter().map(|p| p.slice(start, len)).collect::<Vec<_>>();
                        &slices
                    };
                    let page = union_page(&target, &expected, &source.order, len, |i| values[i].column(0))?;
                    emit(output, &mut total, page).await?;
                }
            }
        }
    }
    Ok(total)
}

// SQL and workers attach different logical tags to nested Arrow fields.
// Compare the ordered record layout, including child names and nullability.
// Dense tensor validity is checked on visible elements by the store.
pub(super) fn same_layout(left: &DataType, right: &DataType) -> bool {
    layout(left, right, false)
}

/// Rows read from a table may hold a large byte value inside a list or a
/// record as the descriptor of its stored content (`stored`).
fn layout(left: &DataType, right: &DataType, stored: bool) -> bool {
    use DataType::*;
    let field = |a: &arrow_schema::FieldRef, b: &arrow_schema::FieldRef| {
        a.name() == b.name()
            && a.is_nullable() == b.is_nullable()
            && layout(a.data_type(), b.data_type(), stored)
    };
    match (left, right) {
        (List(a), List(b)) => field(a, b),
        (Struct(a), Struct(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| field(a, b)),
        (FixedSizeList(a, n), FixedSizeList(b, m)) => n == m && a.data_type() == b.data_type(),
        (Timestamp(a, _), Timestamp(b, _)) => a == b,
        (Binary, FixedSizeBinary(52)) => true,
        (FixedSizeBinary(52), Binary) => stored,
        _ => left == right,
    }
}

pub(super) fn validate(page: &RecordBatch, target: &ArrowSchema, spec: &SqlSpec) -> Result<()> {
    if page.num_columns() != target.fields.len() + usize::from(spec.filtered())
        || page.schema_ref().fields.iter().zip(&target.fields).enumerate().any(|(i, (actual, expected))| {
            actual.name() != expected.name()
                || !same_layout(actual.data_type(), expected.data_type())
                || !expected.is_nullable() && page.column(i).null_count() != 0
        })
    {
        return Err(invalid("SQL result differs from the declared schema"));
    }
    Ok(())
}

pub(super) fn union_page<'a>(
    target: &SchemaRef,
    expected: &arrow_schema::Fields,
    order: &[Option<usize>],
    rows: usize,
    column: impl Fn(usize) -> &'a ArrayRef,
) -> Result<RecordBatch> {
    let mut values = Vec::with_capacity(order.len());
    let mut fields = None;
    for (column_index, (field, index)) in target.fields.iter().zip(order).enumerate() {
        let array = if let Some(i) = index {
            let data = column(*i);
            if !layout(data.data_type(), expected[*i].data_type(), true)
                || !expected[*i].is_nullable() && data.null_count() != 0
            {
                return Err(invalid("Union input differs from its declared schema"));
            }
            if data.data_type() != field.data_type() && layout(data.data_type(), field.data_type(), true) {
                // In particular a 52-byte inline blob is still inline.
                fields.get_or_insert_with(|| target.fields.to_vec())[column_index] =
                    Arc::new(field.as_ref().clone().with_data_type(data.data_type().clone()));
                data.clone()
            } else {
                cast(data, field.data_type())?
            }
        } else {
            new_null_array(field.data_type(), rows)
        };
        values.push(array);
    }

    let target = fields.map_or_else(|| target.clone(), |fields| Arc::new(ArrowSchema::new(fields)));
    batch(target, values, rows)
}
