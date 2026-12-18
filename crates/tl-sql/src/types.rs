use super::InputSchema;
use arrow_array::{Array, FixedSizeListArray, RecordBatch};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType as Arrow, Field as Column, Schema as ArrowSchema, SchemaRef, TimeUnit,
};
use std::sync::Arc;
use tl_core::{Error, Result, invalid};
use tl_graph::{Field, Schema, TypeSpec as Ty};

pub fn arrow(schema: &Schema) -> Result<SchemaRef> {
    let fields = schema.iter().map(|f| column(&f.name, &f.ty)).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(ArrowSchema::new(fields)))
}

pub(super) fn fields(schema: &ArrowSchema) -> Result<Schema> {
    schema.fields().iter().map(|f| Ok(Field::new(f.name(), logical(f)?))).collect()
}

fn column(name: &str, ty: &Ty) -> Result<Column> {
    let data = match ty {
        Ty::Nullable(t) => return Ok(column(name, t)?.with_nullable(true)),
        Ty::Bool => Arrow::Boolean,
        Ty::Int => Arrow::Int64,
        Ty::Float => Arrow::Float64,
        Ty::Str => Arrow::Utf8,
        Ty::Bytes => Arrow::Binary,
        Ty::Timestamp => Arrow::Timestamp(TimeUnit::Microsecond, None),
        Ty::List(t) => Arrow::List(Arc::new(column("item", t)?)),
        Ty::Blob | Ty::Tensor(_) | Ty::Named(_) => {
            let data = match ty {
                Ty::Blob => Arrow::FixedSizeBinary(52),
                Ty::Tensor(args) if args.len() > 1 => tensor(args)?,
                // Opaque until the owner supplies the physical layout.
                _ => Arrow::BinaryView,
            };
            return Ok(Column::new(name, data, false).with_metadata(
                [("tensorlane.type".into(), serde_json::to_string(ty).map_err(tl_core::runtime)?)].into(),
            ));
        }
    };
    Ok(Column::new(name, data, false))
}

fn tensor(args: &[String]) -> Result<Arrow> {
    let dtype = dtype(&args[0])?;
    let width = args[1..]
        .iter()
        .try_fold(1i32, |n, d| n.checked_mul(d.parse().ok()?).filter(|w| *w > 0))
        .ok_or_else(|| invalid("invalid SQL tensor dimensions"))?;
    Ok(Arrow::FixedSizeList(Arc::new(Column::new("item", dtype, true)), width))
}

fn dtype(name: &str) -> Result<Arrow> {
    Ok(match name {
        "f16" => Arrow::Float16,
        "f32" => Arrow::Float32,
        "f64" => Arrow::Float64,
        "i8" => Arrow::Int8,
        "i16" => Arrow::Int16,
        "i32" => Arrow::Int32,
        "i64" => Arrow::Int64,
        "u8" => Arrow::UInt8,
        "u16" => Arrow::UInt16,
        "u32" => Arrow::UInt32,
        "u64" => Arrow::UInt64,
        "bool" => Arrow::Boolean,
        dtype => return Err(invalid(format!("unsupported SQL tensor element type {dtype}"))),
    })
}

fn logical(col: &Column) -> Result<Ty> {
    let ty = if let Some(tag) = col.metadata().get("tensorlane.type") {
        serde_json::from_str(tag).map_err(|_| invalid("invalid SQL type metadata"))?
    } else {
        match col.data_type() {
            Arrow::BinaryView => Ty::Bytes,
            Arrow::Boolean => Ty::Bool,
            t if t.is_integer() => Ty::Int,
            t if t.is_floating() || t.is_decimal() => Ty::Float,
            Arrow::Utf8 | Arrow::LargeUtf8 | Arrow::Utf8View => Ty::Str,
            Arrow::Binary | Arrow::FixedSizeBinary(_) => Ty::Bytes,
            Arrow::LargeBinary => Ty::Bytes,
            Arrow::Timestamp(..) | Arrow::Date32 | Arrow::Date64 => Ty::Timestamp,
            Arrow::List(item)
            | Arrow::LargeList(item)
            | Arrow::FixedSizeList(item, _)
            | Arrow::ListView(item)
            | Arrow::LargeListView(item) => {
                let item = logical(item)?;
                if matches!(item, Ty::List(_))
                    || matches!(&item, Ty::Nullable(t) if matches!(**t, Ty::List(_)))
                {
                    return Err(invalid("nested list in stored SQL output"));
                }
                Ty::List(Box::new(item))
            }
            Arrow::Null => return Err(invalid("cast untyped NULL in SQL output to a concrete type")),
            t => return Err(invalid(format!("unsupported SQL result type {t} for {}", col.name()))),
        }
    };
    Ok(if col.is_nullable() { Ty::Nullable(Box::new(ty)) } else { ty })
}

/// The storage schema can distinguish physical representations which the
/// graph intentionally leaves abstract. Never infer one from the first row.
pub(super) fn bound(binding: &InputSchema) -> Result<SchemaRef> {
    let Some(physical) = &binding.physical else {
        return arrow(&binding.fields);
    };
    if physical.fields.len() != binding.fields.len() {
        return Err(invalid("wrong SQL physical schema width"));
    }
    let mut fields = Vec::with_capacity(binding.fields.len());
    for (field, actual) in binding.fields.iter().zip(&physical.fields) {
        let expected = column(&field.name, &field.ty)?;
        let ty = match &field.ty {
            Ty::Nullable(ty) => ty.as_ref(),
            ty => ty,
        };
        let ok = match (ty, actual.data_type()) {
            (ty, actual) if ty.contains_blob() => super::blobs::compatible(expected.data_type(), actual),
            (Ty::Tensor(args), Arrow::FixedSizeList(item, n)) => {
                *n > 0
                    && (args.is_empty() || dtype(&args[0])? == *item.data_type())
                    && (args.len() < 2 || matches!(expected.data_type(), Arrow::FixedSizeList(_, m) if n==m))
            }
            (Ty::Tensor(_), _) => false,
            _ => expected.data_type() == actual.data_type(),
        };
        if !ok || actual.name() != &field.name {
            return Err(Error::Schema(format!("incompatible physical SQL field {}", field.name)));
        }
        fields.push(expected.with_data_type(actual.data_type().clone()));
    }
    Ok(Arc::new(ArrowSchema::new(fields)))
}

// An unused column must not force a layout lookup. Require a concrete
// representation on the actual projection before opening a stored scan.
pub(super) fn require_layout(schema: &ArrowSchema) -> Result<()> {
    for field in &schema.fields {
        if field.data_type() == &Arrow::BinaryView && field.metadata().contains_key("tensorlane.type") {
            return Err(Error::Schema(format!("supply the Arrow schema for column {}", field.name())));
        }
    }
    Ok(())
}

pub(super) enum Mode {
    Native,
    View,
    Filtered(String),
}

/// Convert DataFusion's integer widths, string views and other expression
/// results to the graph's storage types. Keep opaque projections verbatim.
pub(super) fn output(schema: &SchemaRef, mode: &Mode) -> Result<SchemaRef> {
    let mut logical = fields(schema)?;
    if let Mode::Filtered(name) = mode {
        let last = logical
            .last_mut()
            .filter(|f| f.name == *name && f.ty == Ty::Int)
            .ok_or_else(|| invalid("missing SQL filter ordinal"))?;
        last.name = super::ordinal::POSITION.into();
    }
    let fields = schema
        .fields
        .iter()
        .zip(&logical)
        .map(|(field, f)| {
            // A list carries the blob tag on its child. Reconstructing it
            // from the logical type would turn inline items into handles.
            if field.metadata().contains_key("tensorlane.type") || f.ty.contains_blob() {
                Ok(field.clone())
            } else {
                Ok(Arc::new(column(&f.name, &f.ty)?))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// Storage can mark a whole column nullable even for a non-nullable graph
/// field. Validate values before rebinding. Never coerce stale input types.
pub(super) fn rebind(batch: RecordBatch, schema: &SchemaRef, mode: &Mode) -> Result<RecordBatch> {
    let output = !matches!(mode, Mode::Native);
    if batch.schema_ref() == schema {
        return Ok(batch);
    }
    if batch.num_columns() != schema.fields.len() {
        return Err(invalid("wrong SQL column count"));
    }
    let (source, mut arrays, rows) = batch.into_parts();
    for (i, ((actual, column), field)) in
        source.fields.iter().zip(&mut arrays).zip(&schema.fields).enumerate()
    {
        let name = match mode {
            Mode::Filtered(name) if i + 1 == schema.fields.len() => name,
            _ => field.name(),
        };
        let mismatch = || {
            Error::Schema(format!(
                "SQL schema mismatch for {}: expected {}, got {}",
                field.name(),
                field.data_type(),
                actual.data_type()
            ))
        };
        if actual.name() != name || (!field.is_nullable() && column.null_count() > 0) {
            return Err(mismatch());
        }
        if column.data_type() == field.data_type() {
            continue;
        }
        if let Some(rebound) = super::blobs::mixed_column(column, field)? {
            *column = rebound;
            continue;
        }
        match (column.data_type(), field.data_type()) {
            (Arrow::FixedSizeList(a, n), Arrow::FixedSizeList(b, m))
                if n == m && a.data_type() == b.data_type() =>
            {
                let list = column.as_any().downcast_ref::<FixedSizeListArray>().ok_or_else(mismatch)?;
                *column = Arc::new(
                    FixedSizeListArray::try_new(b.clone(), *m, list.values().clone(), list.nulls().cloned())
                        .map_err(|_| mismatch())?,
                );
            }
            (a, b)
                if output
                    || matches!(
                        (a, b),
                        (
                            Arrow::Timestamp(TimeUnit::Microsecond, _),
                            Arrow::Timestamp(TimeUnit::Microsecond, _)
                        )
                    )
                    || matches!((a,b),(Arrow::List(x), Arrow::List(y)) if x.data_type()==y.data_type()) =>
            {
                let options = CastOptions { safe: false, ..Default::default() };
                *column = cast_with_options(column, field.data_type(), &options)
                    .map_err(|e| Error::Schema(format!("SQL column {}: {e}", field.name())))?;
            }
            _ => return Err(mismatch()),
        }
    }
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
        .map_err(|e| Error::Schema(e.to_string()))
}
