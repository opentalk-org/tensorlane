//! Logical types of the graph as Arrow types, and the checks between them.
use crate::InputSchema;
use arrow_array::{Array, RecordBatch};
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

pub fn fields(schema: &ArrowSchema) -> Result<Schema> {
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
        Ty::Blob | Ty::Tensor(_) | Ty::Named(_) | Ty::Record(..) => {
            let data = match ty {
                Ty::Record(_, fields) => {
                    let mut children = Vec::with_capacity(fields.len());
                    for child in fields {
                        let mut field = column(&child.name, &child.ty)?;
                        if child.key {
                            field.metadata_mut().insert("tl.key".into(), "true".into());
                        }
                        children.push(field);
                    }
                    Arrow::Struct(children.into())
                }
                Ty::Blob => Arrow::FixedSizeBinary(52),
                Ty::Tensor(args) => tensor(args)?,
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

// The canonical layout of `tl_graph::tensor_layout`, with non-null elements,
// identical to worker output and stored columns.
fn tensor(args: &[String]) -> Result<Arrow> {
    use tl_graph::TensorLayout as L;
    let list = |ty| Arrow::List(Arc::new(Column::new("item", ty, false)));
    Ok(match tl_graph::tensor_layout(args).ok_or_else(|| invalid("invalid SQL tensor type"))? {
        L::Values => list(Arrow::Float64),
        L::Dynamic(dtype) => Arrow::Struct(
            vec![
                Column::new("shape", list(Arrow::UInt64), false),
                Column::new("values", list(self::dtype(dtype)?), false),
            ]
            .into(),
        ),
        L::Fixed(dtype, width) => {
            Arrow::FixedSizeList(Arc::new(Column::new("item", self::dtype(dtype)?, false)), width)
        }
    })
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
            // A scale-0 decimal is a whole number: DataFusion widens mixed
            // integer arithmetic such as `ROW_NUMBER() - 1` to one. `rebind`
            // casts it to int with overflow checks.
            Arrow::Decimal32(_, 0)
            | Arrow::Decimal64(_, 0)
            | Arrow::Decimal128(_, 0)
            | Arrow::Decimal256(_, 0) => Ty::Int,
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
pub(crate) fn bound(binding: &InputSchema) -> Result<SchemaRef> {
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
            (ty, actual) if ty.contains_blob() => crate::blobs::compatible(expected.data_type(), actual),
            (Ty::Tensor(args), _) if args.len() <= 1 => expected.data_type() == actual.data_type(),
            (Ty::Tensor(args), Arrow::FixedSizeList(item, n)) => {
                dtype(&args[0])? == *item.data_type()
                    && matches!(expected.data_type(), Arrow::FixedSizeList(_, m) if n==m)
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
pub(crate) fn require_layout(schema: &ArrowSchema) -> Result<()> {
    for field in &schema.fields {
        if field.data_type() == &Arrow::BinaryView && field.metadata().contains_key("tensorlane.type") {
            return Err(Error::Schema(format!("supply the Arrow schema for column {}", field.name())));
        }
    }
    Ok(())
}

pub(crate) enum Mode {
    Native,
    Decisions,
    View,
    Filtered(String),
}

/// Convert DataFusion's integer widths, string views and other expression
/// results to the graph's storage types. Keep opaque projections verbatim.
pub(crate) fn output(schema: &SchemaRef, mode: &Mode) -> Result<SchemaRef> {
    let mut logical = fields(schema)?;
    if let Mode::Filtered(name) = mode {
        let last = logical
            .last_mut()
            .filter(|f| f.name == *name && f.ty == Ty::Int)
            .ok_or_else(|| invalid("missing SQL filter ordinal"))?;
        last.name = crate::exec::POSITION.into();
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
pub(crate) fn rebind(batch: RecordBatch, schema: &SchemaRef, mode: &Mode) -> Result<RecordBatch> {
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
        if let Some(rebound) = crate::blobs::mixed_column(column, field)? {
            *column = rebound;
            continue;
        }
        if !output {
            return Err(mismatch());
        }
        let options = CastOptions { safe: false, ..Default::default() };
        *column = cast_with_options(column, field.data_type(), &options)
            .map_err(|e| Error::Schema(format!("SQL column {}: {e}", field.name())))?;
    }
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
        .map_err(|e| Error::Schema(e.to_string()))
}
